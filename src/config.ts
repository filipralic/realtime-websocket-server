import { hostname } from 'node:os';
import { z } from 'zod';

const schema = z.object({
  PORT: z.coerce.number().int().positive().default(8080),
  LOG_LEVEL: z.enum(['fatal', 'error', 'warn', 'info', 'debug', 'trace', 'silent']).default('info'),
  NODE_ID: z.string().optional(),
  REDIS_URL: z.string().url().optional(),
  JWT_SECRET: z.string().min(32, 'JWT_SECRET must be at least 32 characters'),
  TOKEN_TTL_SECONDS: z.coerce.number().int().positive().default(900),
  ALLOWED_ORIGINS: z.string().default('*'),
  HEARTBEAT_INTERVAL_MS: z.coerce.number().int().positive().default(30_000),
  MAX_CONNECTIONS: z.coerce.number().int().positive().default(10_000),
  MAX_CONNECTIONS_PER_USER: z.coerce.number().int().positive().default(5),
  SHUTDOWN_TIMEOUT_MS: z.coerce.number().int().positive().default(10_000),
});

export const loadConfig = (env: NodeJS.ProcessEnv = process.env) => {
  const parsed = schema.safeParse(env);
  if (!parsed.success) {
    throw new Error(
      `Invalid configuration:\n${parsed.error.issues.map((i) => `  - ${i.path.join('.')}: ${i.message}`).join('\n')}`,
    );
  }
  const c = parsed.data;
  return {
    ...c,
    NODE_ID: c.NODE_ID || hostname(),
    allowedOrigins:
      c.ALLOWED_ORIGINS === '*'
        ? ('*' as const)
        : c.ALLOWED_ORIGINS.split(',').map((s) => s.trim()),
  };
};
