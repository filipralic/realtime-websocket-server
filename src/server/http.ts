import { readFile } from 'node:fs/promises';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { TokenService } from '../auth/token-service.js';
import type { RealtimeServer } from './realtime-server.js';

const PUBLIC_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), '../../public');
const STATIC: Record<string, { file: string; type: string }> = {
  '/': { file: 'index.html', type: 'text/html; charset=utf-8' },
  '/realtime-client.js': { file: 'realtime-client.js', type: 'text/javascript; charset=utf-8' },
};

const json = (res: ServerResponse, status: number, body: unknown) => {
  res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));
};

const readBody = async (req: IncomingMessage, limit = 4096): Promise<string> => {
  let body = '';
  for await (const chunk of req) {
    body += chunk;
    if (body.length > limit) throw new Error('Body too large');
  }
  return body;
};

/**
 * Plain node:http server hosting:
 *   POST /auth/token   demo identity provider (issues JWTs)
 *   GET  /health/live  liveness
 *   GET  /health/ready readiness (503 while draining, so the LB stops routing new clients here)
 *   GET  /metrics      Prometheus metrics
 *   GET  /             demo web client
 *   WS   /ws           the WebSocket endpoint (upgrade handled by RealtimeServer)
 */
export const createHttpServer = (realtime: RealtimeServer, tokens: TokenService): Server => {
  const server = createServer(async (req, res) => {
    try {
      const url = new URL(req.url ?? '/', 'http://localhost');

      if (req.method === 'POST' && url.pathname === '/auth/token') {
        const { username, ttlSeconds } = JSON.parse((await readBody(req)) || '{}') as {
          username?: unknown;
          ttlSeconds?: unknown;
        };
        if (typeof username !== 'string' || !/^[a-zA-Z0-9_-]{2,32}$/.test(username)) {
          return json(res, 400, { error: 'username must be 2-32 chars: letters, digits, _ or -' });
        }
        // Short TTLs let the demo show token-expiry handling; bounded to keep it sane.
        const ttl =
          typeof ttlSeconds === 'number' ? Math.min(Math.max(ttlSeconds, 5), 3600) : undefined;
        return json(res, 200, tokens.issue(username, ttl));
      }

      if (req.method === 'GET' && url.pathname === '/health/live')
        return json(res, 200, { status: 'ok' });
      if (req.method === 'GET' && url.pathname === '/health/ready') {
        return realtime.isDraining
          ? json(res, 503, { status: 'draining', nodeId: realtime.nodeId })
          : json(res, 200, {
              status: 'ok',
              nodeId: realtime.nodeId,
              connections: realtime.registry.size,
            });
      }
      if (req.method === 'GET' && url.pathname === '/metrics') {
        res.writeHead(200, { 'content-type': realtime.metrics.register.contentType });
        return res.end(await realtime.metrics.register.metrics());
      }

      const asset = req.method === 'GET' ? STATIC[url.pathname] : undefined;
      if (asset) {
        const content = await readFile(path.join(PUBLIC_DIR, asset.file)).catch(() => null);
        if (!content)
          return json(res, 404, { error: 'Not found (did you run npm run build:client?)' });
        res.writeHead(200, { 'content-type': asset.type, 'cache-control': 'no-cache' });
        return res.end(content);
      }

      json(res, 404, { error: 'Not found' });
    } catch {
      json(res, 400, { error: 'Bad request' });
    }
  });

  server.on('upgrade', (req, socket, head) => realtime.handleUpgrade(req, socket, head));
  return server;
};
