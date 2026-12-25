import { type Duration, toMs } from "./clock.js";

export interface Backoff {
  /** Wait after the first failure. Default "1s". */
  first?: Duration;
  /** Each further wait is this many times longer. Default 2. */
  factor?: number;
  /** No wait is longer than this. Default "1m". */
  max?: Duration;
  /** The share of each wait that is random, from 0 to 1. Default 0.5. */
  jitter?: number;
}

export interface StepOptions {
  /** How often the step may fail before it fails for good. Default 3. */
  attempts?: number;
  backoff?: Backoff;
  /** Limit for one attempt. When it passes, the attempt has failed and its AbortSignal fires. */
  timeout?: Duration;
  /**
   * How often the process may die in the middle of this step before the step
   * fails for good. Stops a step that kills its worker from doing so forever.
   * Default 10.
   */
  maxCrashes?: number;
}

export interface StepPolicy {
  attempts: number;
  maxCrashes: number;
  timeout: number | undefined;
  /** Milliseconds to wait after the given number of failures. `random` is from 0 to 1. */
  delay(failures: number, random: number): number;
}

export function policy(options: StepOptions = {}): StepPolicy {
  const { attempts = 3, maxCrashes = 10, backoff = {} } = options;
  const first = toMs(backoff.first ?? "1s");
  const max = toMs(backoff.max ?? "1m");
  const { factor = 2, jitter = 0.5 } = backoff;
  if (!Number.isInteger(attempts) || attempts < 1) throw new RangeError("attempts must be a whole number from 1");
  if (!Number.isInteger(maxCrashes) || maxCrashes < 1) throw new RangeError("maxCrashes must be a whole number from 1");
  if (!(factor >= 1)) throw new RangeError("backoff.factor must be at least 1");
  if (!(jitter >= 0 && jitter <= 1)) throw new RangeError("backoff.jitter must be from 0 to 1");
  return {
    attempts,
    maxCrashes,
    timeout: options.timeout === undefined ? undefined : toMs(options.timeout),
    delay(failures, random) {
      const growth = Math.min(factor ** (failures - 1), Number.MAX_SAFE_INTEGER);
      return Math.round(Math.min(max, first * growth) * (1 - jitter * random));
    },
  };
}
