/**
 * The sum of the known lags, as a decimal string; `null` when none is known, so a group with no
 * committed offsets never reads as a group with zero lag.
 */
export function sumKnownLags(lags: Iterable<string | null>): string | null {
  let total: bigint | null = null;
  for (const lag of lags) {
    if (lag !== null) total = (total ?? 0n) + BigInt(lag);
  }
  return total === null ? null : total.toString();
}
