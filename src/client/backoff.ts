export interface BackoffOptions {
  initialMs: number;
  maxMs: number;
  factor: number;
}

export const DEFAULT_BACKOFF: BackoffOptions = { initialMs: 500, maxMs: 15_000, factor: 2 };

/**
 * Exponential backoff with FULL jitter: delay = random(0, min(max, initial * factor^attempt)).
 *
 * Jitter matters most for real-time servers: when a node restarts, thousands of clients
 * disconnect at the same instant. Without jitter they'd all reconnect in synchronized waves
 * (thundering herd) and could knock over the remaining nodes.
 */
export const computeBackoff = (
  attempt: number,
  options: BackoffOptions = DEFAULT_BACKOFF,
  random: () => number = Math.random,
): number => {
  const ceiling = Math.min(options.maxMs, options.initialMs * options.factor ** attempt);
  return Math.floor(random() * ceiling);
};
