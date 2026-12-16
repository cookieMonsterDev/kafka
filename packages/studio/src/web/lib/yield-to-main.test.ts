import { afterEach, describe, expect, it, vi } from 'vitest';
import { yieldToMain } from './yield-to-main';

afterEach(() => {
  vi.unstubAllGlobals();
  vi.useRealTimers();
});

describe('yieldToMain', () => {
  it('uses scheduler.yield() when the browser has it', async () => {
    const schedulerYield = vi.fn(() => Promise.resolve());
    vi.stubGlobal('scheduler', { yield: schedulerYield });

    await yieldToMain();

    expect(schedulerYield).toHaveBeenCalledOnce();
  });

  it('falls back to a setTimeout task without scheduler.yield()', async () => {
    vi.stubGlobal('scheduler', undefined);
    vi.useFakeTimers();
    let isResolved = false;

    const yielded = yieldToMain().then(() => {
      isResolved = true;
    });
    await Promise.resolve();
    expect(isResolved).toBe(false);

    await vi.runAllTimersAsync();
    await yielded;
    expect(isResolved).toBe(true);
  });
});
