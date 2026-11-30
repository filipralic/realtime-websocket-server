import { WebSocket } from 'ws';
import type { ServerMessage } from '../../src/protocol/types.js';

/** Low-level client for protocol-level tests (status codes, raw frames, no auto-pong). */
export const rawConnect = (url: string, options: ConstructorParameters<typeof WebSocket>[2] = {}) =>
  new Promise<{ ws: WebSocket; frames: ServerMessage[] }>((resolve, reject) => {
    const ws = new WebSocket(url, options);
    const frames: ServerMessage[] = [];
    ws.on('message', (d) => frames.push(JSON.parse(d.toString()) as ServerMessage));
    ws.once('open', () => resolve({ ws, frames }));
    ws.once('unexpected-response', (_req, res) => reject(new Error(`HTTP ${res.statusCode}`)));
    ws.once('error', reject);
  });
