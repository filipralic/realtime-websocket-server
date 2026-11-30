import { describe, expect, it } from 'vitest';
import { computeBackoff } from '../../src/client/backoff.js';

describe('computeBackoff (exponential, full jitter)', () => {
  const opts = { initialMs: 500, maxMs: 15_000, factor: 2 };

  it('grows exponentially at the upper bound', () => {
    expect([0, 1, 2, 3].map((a) => computeBackoff(a, opts, () => 0.9999))).toEqual([
      499, 999, 1999, 3999,
    ]);
  });

  it('is capped at maxMs', () => {
    expect(computeBackoff(20, opts, () => 0.9999)).toBe(14_998);
  });

  it('spreads clients uniformly between 0 and the ceiling (no thundering herd)', () => {
    expect(computeBackoff(3, opts, () => 0)).toBe(0);
    const samples = Array.from({ length: 1000 }, () => computeBackoff(3, opts));
    expect(Math.min(...samples)).toBeLessThan(400);
    expect(Math.max(...samples)).toBeGreaterThan(3600);
  });
});
