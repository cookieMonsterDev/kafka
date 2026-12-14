interface YieldingScheduler {
  yield(): Promise<void>;
}

/** Lets the browser handle input and paint before a long loop continues: `scheduler.yield()` where supported, otherwise a `setTimeout` task. */
export function yieldToMain(): Promise<void> {
  const { scheduler } = globalThis as { scheduler?: Partial<YieldingScheduler> };
  if (typeof scheduler?.yield === 'function') return scheduler.yield();
  return new Promise((resolve) => {
    setTimeout(resolve, 0);
  });
}
