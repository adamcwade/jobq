import { describe, it, expect } from "vitest";
import { computeBackoffMs } from "../src/backoff.js";

describe("computeBackoffMs", () => {
  it("doubles per attempt with jitter disabled", () => {
    const opts = { baseMs: 100, maxMs: 100_000, jitter: 0 };
    expect(computeBackoffMs(1, opts)).toBe(100);
    expect(computeBackoffMs(2, opts)).toBe(200);
    expect(computeBackoffMs(3, opts)).toBe(400);
    expect(computeBackoffMs(4, opts)).toBe(800);
  });

  it("caps at maxMs", () => {
    const opts = { baseMs: 100, maxMs: 500, jitter: 0 };
    expect(computeBackoffMs(10, opts)).toBe(500);
  });

  it("jitter scales the delay into [1 - jitter, 1] of the full value", () => {
    const opts = { baseMs: 1000, maxMs: 100_000, jitter: 0.5 };
    expect(computeBackoffMs(1, opts, () => 0)).toBe(1000); // random=0: full delay
    expect(computeBackoffMs(1, opts, () => 1)).toBe(500); // random=1: half delay
    for (let i = 0; i < 100; i++) {
      const d = computeBackoffMs(3, opts);
      expect(d).toBeGreaterThanOrEqual(2000);
      expect(d).toBeLessThanOrEqual(4000);
    }
  });
});
