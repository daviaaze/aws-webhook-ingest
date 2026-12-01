/**
 * Exponential backoff with "full jitter":
 *   delay = random(0, min(cap, base * 2^attempt))
 * Full jitter spreads retries of many concurrent workers evenly, which avoids
 * synchronised retry storms against a recovering downstream.
 * https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/
 */
export interface BackoffOptions {
  baseMs: number;
  capMs: number;
}

/** `attempt` is 0-based: the delay before the 2nd try uses attempt = 0. */
export function computeDelayMs(attempt: number, opts: BackoffOptions, rng: () => number = Math.random): number {
  const ceiling = Math.min(opts.capMs, opts.baseMs * 2 ** attempt);
  return Math.floor(rng() * ceiling);
}

export interface RetryOptions extends BackoffOptions {
  /** Total tries including the first one. */
  maxAttempts: number;
  isRetryable?: (err: unknown) => boolean;
  /** Return false to stop retrying early (e.g. Lambda is about to time out). */
  canWait?: (delayMs: number) => boolean;
  onRetry?: (info: { attempt: number; delayMs: number; error: unknown }) => void;
  sleep?: (ms: number) => Promise<void>;
  rng?: () => number;
}

const defaultSleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

export async function retryWithBackoff<T>(fn: (attempt: number) => Promise<T>, opts: RetryOptions): Promise<T> {
  const sleep = opts.sleep ?? defaultSleep;
  const isRetryable = opts.isRetryable ?? (() => true);
  for (let attempt = 0; ; attempt++) {
    try {
      return await fn(attempt);
    } catch (error) {
      const lastTry = attempt + 1 >= opts.maxAttempts;
      if (lastTry || !isRetryable(error)) throw error;
      const delayMs = computeDelayMs(attempt, opts, opts.rng);
      if (opts.canWait && !opts.canWait(delayMs)) throw error;
      opts.onRetry?.({ attempt: attempt + 1, delayMs, error });
      await sleep(delayMs);
    }
  }
}
