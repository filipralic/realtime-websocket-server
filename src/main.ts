import { pino } from 'pino';
import { TokenService } from './auth/token-service.js';
import { loadConfig } from './config.js';
import { createMemoryAdapters } from './scaling/memory.js';
import { createRedisAdapters } from './scaling/redis.js';
import { createHttpServer } from './server/http.js';
import { RealtimeServer } from './server/realtime-server.js';

const config = loadConfig();
const logger = pino({ level: config.LOG_LEVEL, base: { node: config.NODE_ID } });

// Redis => multi-node cluster. No Redis => single node with in-memory adapters (local dev).
const adapters = config.REDIS_URL ? createRedisAdapters(config.REDIS_URL) : createMemoryAdapters();
if (!config.REDIS_URL)
  logger.warn('REDIS_URL not set: running as a single node with in-memory state');

const tokens = new TokenService(config.JWT_SECRET, config.TOKEN_TTL_SECONDS);
const realtime = new RealtimeServer({
  nodeId: config.NODE_ID,
  tokens,
  adapters,
  logger,
  allowedOrigins: config.allowedOrigins,
  heartbeatIntervalMs: config.HEARTBEAT_INTERVAL_MS,
  maxConnections: config.MAX_CONNECTIONS,
  maxConnectionsPerUser: config.MAX_CONNECTIONS_PER_USER,
});
const server = createHttpServer(realtime, tokens);

server.listen(config.PORT, () =>
  logger.info({ port: config.PORT, redis: Boolean(config.REDIS_URL) }, 'listening'),
);

let stopping = false;
const shutdown = async (signal: string) => {
  if (stopping) return;
  stopping = true;
  logger.info({ signal, connections: realtime.registry.size }, 'draining');
  await realtime.shutdown(config.SHUTDOWN_TIMEOUT_MS);
  server.close();
  await adapters.close();
  logger.info('stopped');
  process.exit(0);
};
process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));
