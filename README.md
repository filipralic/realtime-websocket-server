# Realtime WebSocket Server

[![CI](https://github.com/filipralic/realtime-websocket-server/actions/workflows/ci.yml/badge.svg)](https://github.com/filipralic/realtime-websocket-server/actions/workflows/ci.yml)
![Node](https://img.shields.io/badge/node-22-339933?logo=node.js&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-strict-3178C6?logo=typescript&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-pub%2Fsub%20%2B%20streams-DC382D?logo=redis&logoColor=white)
![License](https://img.shields.io/badge/license-MIT-blue)

A horizontally scalable real-time chat backend built on raw WebSockets (`ws`, no Socket.IO), with a small resilient
client SDK. It's built to show what makes real-time systems hard in production: authenticating long-lived connections,
detecting dead peers, surviving reconnects **without losing or duplicating messages**, and running many nodes behind a
load balancer.

![Demo: a client goes offline, keeps typing, reconnects and catches up](docs/demo.png)

_The demo page (`npm run dev`, then open http://localhost:8080). Alice goes offline. Bob's messages are replayed when she
reconnects, and the message she typed while offline is delivered exactly once._

| Topic                       | How it's demonstrated                                                                                                                                                                                                                                                      |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Real-time communication** | Rooms, broadcast, presence, typing indicators, acknowledgements, RTT measurement, over a small typed JSON protocol ([`protocol/types.ts`](src/protocol/types.ts))                                                                                                          |
| **Connection management**   | Heartbeats (ping/pong) that terminate dead peers, backpressure (slow consumers are disconnected), per-connection token-bucket rate limiting, max payload, per-node and per-user connection limits, strictly ordered per-connection processing, graceful drain on `SIGTERM` |
| **Authentication**          | JWT verified **during the HTTP upgrade**, so bad requests never get a socket (401/403/429/503). Origin allow-list against Cross-Site WebSocket Hijacking. Token expiry enforced _on open connections_ (close code `4001`)                                                  |
| **Reconnection logic**      | Client SDK with exponential backoff and **full jitter**, close-code-aware strategy, app-level heartbeat for half-open connections, **resume from the last message id**, **offline outbox**, server-side de-duplication                                                     |
| **Horizontal scaling**      | Stateless nodes. **Redis pub/sub** fans messages out across nodes, **Redis Streams** store per-room history and resume cursors, a **Redis sorted set** holds presence with TTLs. nginx `least_conn` in front of 3 replicas, with no sticky sessions needed                 |

---

## Architecture

```mermaid
flowchart LR
  subgraph clients[Clients]
    A[Browser A]:::c
    B[Browser B]:::c
    C[Service C]:::c
  end
  LB[nginx<br/>least_conn]
  subgraph cluster[Stateless WebSocket nodes]
    N1[node 1<br/>local sockets only]
    N2[node 2]
    N3[node 3]
  end
  subgraph redis[Redis]
    PS[(pub/sub<br/>room:*)]
    ST[(Streams<br/>history:*)]
    PR[(Sorted sets<br/>presence:*)]
  end
  A & B & C -->|wss + JWT| LB --> N1 & N2 & N3
  N1 & N2 & N3 <-->|publish / subscribe| PS
  N1 & N2 & N3 -->|XADD / XRANGE| ST
  N1 & N2 & N3 -->|ZADD with TTL| PR
  classDef c fill:none
```

**Message path:** client → any node → validate, rate-limit, de-duplicate → **one atomic Lua script** that runs `XADD`
(assigning a monotonic id) and `PUBLISH room:<name>` → **every** node subscribed to that room writes it to its local
sockets → `ack` back to the sender.

> **Why atomic?** The first version ran `XADD` and `PUBLISH` as two calls. With several nodes, node A could get id 5 and
> node B id 6, but B's publish arrived first. Clients then saw 6 before 5, and because the resume cursor had already
> moved past 5, they discarded it as "already seen". CI's 3-node load test caught this (only 59% of messages delivered).
> Redis runs Lua scripts one at a time, so publish order now always equals id order, and the load test fails the build
> on any missing message.

Each node only holds its **own** sockets in memory, plus indexes by user and room
([`connection-registry.ts`](src/server/connection-registry.ts)). A node subscribes to a room's channel while it has at
least one local member, and unsubscribes when the last one leaves, so traffic scales with _interest_, not with cluster
size. Everything shared lives behind four small interfaces ([`scaling/ports.ts`](src/scaling/ports.ts)) with Redis and
in-memory implementations.

---

## Reconnection without gaps or duplicates

This is the part most WebSocket demos skip. The [client SDK](src/client/realtime-client.ts) (5 KB, browser and Node 22)
handles it:

| Mechanism                                                              | What it solves                                                                                                                                                                                                                                                       |
| ---------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Exponential backoff + full jitter** (`random(0, min(cap, base·2ⁿ))`) | After a node restart, thousands of clients reconnect spread out instead of all at once, so the remaining nodes don't get stampeded. The attempt counter only resets once a connection is _healthy_ (welcome received), so a flapping server can't cause a tight loop |
| **Close-code strategy**                                                | `1012` server restart → reconnect within ~1 s (the LB picks a healthy node) · `4001` token expired → fetch a **fresh token**, then reconnect · `4009` slow consumer → reconnect and resume · `1008` policy violation → **stop** retrying                             |
| **Failure detection**                                                  | A connection error is treated as fatal for that socket even if the runtime never fires `close` (Node 22's WebSocket does exactly that on a refused connection, which CI caught). Attempts that hang are abandoned after a connect timeout                            |
| **App-level heartbeat**                                                | Browsers can't see protocol pings, and a half-open TCP connection can look "open" for minutes. The client pings, and if no pong arrives in time it drops the socket and reconnects                                                                                   |
| **Resume cursor**                                                      | The client tracks the last message id per room and re-joins with `since`. The server replays exactly what was missed from the Redis Stream                                                                                                                           |
| **Subscribe-then-read**                                                | On join, the node subscribes to live traffic _before_ reading history, so a message can't fall into the gap between them. Any overlap is removed by the client's id-based de-duplication                                                                             |
| **Outbox + idempotency**                                               | Messages sent while offline, or sent but never acked, are kept and re-sent after reconnecting. The server de-duplicates by `clientMsgId` (`SET NX GET` in Redis), so retries are safe: at-least-once delivery plus de-duplication means each message is stored once  |
| **`online` event**                                                     | When the browser regains network, the client reconnects immediately instead of waiting out the backoff                                                                                                                                                               |

## Connection management

- **Authentication at the handshake.** Upgrades are handled manually (`noServer: true`). The JWT is verified, along with
  the Origin header, capacity and per-user limits, _before_ `handleUpgrade`. Rejected requests get a plain HTTP status
  and never consume a socket.
- **Expiry on live connections.** Each connection has a timer set to its token's `exp`. When it fires, the server closes
  with `4001` and the client reconnects with a new token.
- **Heartbeat.** Every interval the server pings every socket. A socket that didn't answer the _previous_ ping is
  terminated. The same tick refreshes presence TTLs, so if a node crashes, its users disappear from presence on the other
  nodes within one TTL.
- **Backpressure.** If a socket's `bufferedAmount` exceeds 1 MB, the client isn't reading fast enough. It is
  disconnected with `4009` instead of letting it exhaust server memory, and it then resumes from its cursor.
- **Abuse limits.** Token-bucket rate limiting per connection, then a disconnect after repeated violations. 16 KB max
  frame size (`1009`). Every frame is validated with Zod.
- **Ordering.** Handlers are async, so frames from one connection are chained through a per-connection promise queue.
  Two fast messages can't be stored out of order, and a retried duplicate can't be acked before its original. (A test
  caught this.)
- **Graceful drain.** On `SIGTERM` the node fails `/health/ready`, refuses new upgrades, sends `1012` to every client and
  waits for them to leave. Combined with the client's fast reconnect on `1012`, rolling deploys don't lose messages.

---

## Run it

```bash
# Single node, in-memory adapters, no dependencies
npm install
npm run build:client
JWT_SECRET=dev-secret-dev-secret-dev-secret-123 npm run dev     # http://localhost:8080

# Cluster: nginx + 3 nodes + Redis
docker compose up --build -d                                     # http://localhost:8080
docker compose up -d --scale ws=5                                # scale out
docker compose restart ws                                        # rolling restart: watch clients fail over
npm run smoke                                                    # verify cross-node delivery through the LB
CLIENTS=500 MESSAGES=5 npm run load                              # fan-out latency percentiles
```

Open the page in several tabs. The header shows which **node** each tab is connected to. Try _Simulate network drop_,
_Go offline_, or the **20 s token** option to watch expiry and refresh happen live in the event log.

### Protocol

```jsonc
// client -> server
{ "type": "join", "room": "general", "since": "1796072094793-0" }   // since = resume cursor (optional)
{ "type": "message", "room": "general", "text": "hi", "clientMsgId": "uuid" }
{ "type": "typing", "room": "general" }
{ "type": "ping", "t": 1796072094793 }

// server -> client
{ "type": "welcome", "connectionId": "...", "userId": "alice", "nodeId": "ws-2", "tokenExpiresAt": 1796072994793 }
{ "type": "joined", "room": "general", "members": ["alice","bob"], "history": [/* missed */], "resumed": true }
{ "type": "message", "message": { "id": "1796072094793-0", "room": "general", "from": "bob", "text": "hi", "ts": 1796072094793, "clientMsgId": "..." } }
{ "type": "ack", "clientMsgId": "uuid", "id": "1796072094793-0", "duplicate": false }
```

### HTTP endpoints

|                                      |                                                                                                                                                                                                                                            |
| ------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `WS /ws?token=…`                     | WebSocket endpoint (or an `Authorization: Bearer` header for non-browser clients)                                                                                                                                                          |
| `POST /auth/token`                   | Demo identity provider: `{ "username": "alice", "ttlSeconds": 20 }` → JWT                                                                                                                                                                  |
| `GET /health/live` · `/health/ready` | Liveness · readiness (`503` while draining, so the LB stops sending new clients)                                                                                                                                                           |
| `GET /metrics`                       | Prometheus: `ws_connections`, `ws_rooms`, `ws_upgrade_requests_total{result}`, `ws_disconnects_total{code}`, `ws_messages_received_total{type}`, `ws_rate_limited_total`, `ws_delivery_latency_seconds` (histogram, measured across nodes) |

---

## Testing

```bash
npm test                    # 51 tests; no Redis needed
REDIS_URL=redis://localhost:6379/1 npm test   # + cluster tests over real Redis
```

The integration tests start **several real server nodes in one process**, wired to a shared in-memory broker, and drive
them with the real client SDK over real sockets. They prove the guarantees, not just the happy path:

- A message sent on node 1 reaches a client on node 2. Presence is shared across nodes. Nodes subscribe only while they
  have members.
- **Network drop → 3 messages sent meanwhile → the client reconnects and receives exactly those 3**, with no duplicates.
- A message written **while offline** is delivered once after reconnecting.
- **Graceful shutdown of node 1 → the client gets `1012`, fails over to node 2, and receives the message sent during
  failover.**
- **Token expires** → `4001` → the client fetches a fresh token (`forceRefresh: true`) and reconnects.
- Backoff delays grow `19 → 39 → 79 → 159 → 199 ms` (capped). A policy-violation close stops retries.
- Dead peers (no pong) are terminated. Healthy ones survive. Per-user limit (`429`), draining (`503`), bad token
  (`401`), foreign origin (`403`), oversized frame (`1009`), rate limiting, and `clientMsgId` de-duplication.
- The same cluster scenarios over **real Redis with 3 nodes** (pub/sub, Streams, sorted sets) run in CI.

**CI** (GitHub Actions) runs lint, typecheck and the full test suite against a Redis service container. It then builds
the Docker image, starts **nginx + 3 nodes + Redis**, runs the smoke test through the load balancer (which asserts that
clients are spread over several nodes), runs a 200-client load test, performs a **rolling restart**, and runs the smoke
test again.

A local run on one node (in-memory) delivered 199,000/199,000 messages (200 clients × 5 messages, fanned out to 199
recipients each) with p99 ≈ 400 ms under that burst.

## Project structure

```
src/
  protocol/      wire types + close codes (shared with the client) · Zod schemas (server)
  auth/          JWT issue/verify
  scaling/       ports (Broker, HistoryStore, PresenceStore, DedupStore) · Redis + in-memory adapters
  server/        realtime-server (handshake, lifecycle, routing, heartbeat, drain) · connection · registry · rate limiter · metrics · http
  client/        resilient client SDK + backoff (bundled to public/realtime-client.js)
  main.ts        bootstrap, picks Redis or in-memory, graceful shutdown
public/          demo page
scripts/         smoke test, load test
tests/           unit + multi-node integration (+ real Redis cluster)
```

## License

MIT
