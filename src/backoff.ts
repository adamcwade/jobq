import type { BackoffOptions } from "./types.js";

export const DEFAULT_BACKOFF: Required<BackoffOptions> = {
  baseMs: 1000,
  maxMs: 60_000,
  jitter: 0.5,
};

/**
 * Exponential backoff with jitter.
 *
 * attempt is 1-based (the delivery that just failed). The full delay doubles
 * per attempt (base * 2^(attempt-1)), is capped at maxMs, and is then scaled
 * by a random factor in [1 - jitter, 1]. With defaults: ~0.5-1s, ~1-2s,
 * ~2-4s, ~4-8s, ...
 */
export function computeBackoffMs(
  attempt: number,
  opts: BackoffOptions = {},
  random: () => number = Math.random,
): number {
  const { baseMs, maxMs, jitter } = { ...DEFAULT_BACKOFF, ...opts };
  const exp = Math.min(maxMs, baseMs * Math.pow(2, Math.max(0, attempt - 1)));
  const factor = 1 - jitter * random();
  return Math.max(0, Math.round(exp * factor));
}
