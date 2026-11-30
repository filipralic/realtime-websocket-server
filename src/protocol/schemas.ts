import { z } from 'zod';
import type { ClientMessage } from './types.js';

const room = z
  .string()
  .min(1)
  .max(64)
  .regex(/^[a-zA-Z0-9_-]+$/, 'room may only contain letters, digits, _ and -');

/** Server-side validation of every inbound frame. Never trust the client. */
export const clientMessageSchema: z.ZodType<ClientMessage> = z.discriminatedUnion('type', [
  z.object({
    type: z.literal('join'),
    room,
    since: z
      .string()
      .regex(/^\d+-\d+$/)
      .optional(),
  }),
  z.object({ type: z.literal('leave'), room }),
  z.object({
    type: z.literal('message'),
    room,
    text: z.string().trim().min(1).max(2000),
    clientMsgId: z.string().min(8).max(64),
  }),
  z.object({ type: z.literal('typing'), room }),
  z.object({ type: z.literal('ping'), t: z.number() }),
]);
