import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';
import type { ConnectionRegistry } from './connection-registry.js';

/** Prometheus metrics, exposed on GET /metrics. One registry per node instance. */
export const createMetrics = (
  registry: ConnectionRegistry,
  nodeId: string,
  withDefaults = true,
) => {
  const register = new Registry();
  register.setDefaultLabels({ node: nodeId });
  if (withDefaults) collectDefaultMetrics({ register });

  return {
    register,
    connections: new Gauge({
      name: 'ws_connections',
      help: 'Open WebSocket connections on this node',
      registers: [register],
      collect() {
        this.set(registry.size);
      },
    }),
    rooms: new Gauge({
      name: 'ws_rooms',
      help: 'Rooms with at least one local member (= broker subscriptions)',
      registers: [register],
      collect() {
        this.set(registry.roomCount);
      },
    }),
    upgrades: new Counter({
      name: 'ws_upgrade_requests_total',
      help: 'WebSocket upgrade attempts by result',
      labelNames: ['result'] as const,
      registers: [register],
    }),
    disconnects: new Counter({
      name: 'ws_disconnects_total',
      help: 'Closed connections by close code',
      labelNames: ['code'] as const,
      registers: [register],
    }),
    received: new Counter({
      name: 'ws_messages_received_total',
      help: 'Inbound frames by type',
      labelNames: ['type'] as const,
      registers: [register],
    }),
    sent: new Counter({
      name: 'ws_messages_sent_total',
      help: 'Outbound frames',
      registers: [register],
    }),
    rateLimited: new Counter({
      name: 'ws_rate_limited_total',
      help: 'Frames dropped by rate limiting',
      registers: [register],
    }),
    deliveryLatency: new Histogram({
      name: 'ws_delivery_latency_seconds',
      help: 'Time from a message being accepted to being written to a recipient socket (crosses nodes)',
      buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
      registers: [register],
    }),
  };
};

export type Metrics = ReturnType<typeof createMetrics>;
