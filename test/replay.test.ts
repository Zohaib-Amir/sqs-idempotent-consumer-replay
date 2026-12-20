import { describe, expect, it } from '@jest/globals';
import { runReplay } from '../replay/simulate.js';

describe('replay (simulated data)', () => {
  it('prints the same counts every time for a given seed', async () => {
    const first = await runReplay(42);
    const second = await runReplay(42);
    expect(second).toEqual(first);
  });

  it.each([1, 2, 3, 42])('seed %i: no duplicate or stale applies from the hardened handler', async (seed) => {
    const { naive, hardened } = await runReplay(seed);
    expect(hardened).toMatchObject({
      duplicateSideEffects: 0,
      staleApplied: 0,
      cardsBehind: 0,
      goodRedelivered: 0,
      dlq: 1, // only the poison message
    });
    expect(naive.duplicateSideEffects).toBeGreaterThan(0);
    expect(naive.staleApplied).toBeGreaterThan(0);
  });
});
