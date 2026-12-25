/** Milliseconds, or a number with a unit: "500ms", "30s", "15m", "2h", "3d". */
export type Duration = number | `${number}${"ms" | "s" | "m" | "h" | "d"}`;

const UNITS: Record<string, number> = { ms: 1, s: 1000, m: 60_000, h: 3_600_000, d: 86_400_000 };

export function toMs(duration: Duration): number {
  if (typeof duration === "string") {
    const [, amount, unit] = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(duration) ?? [];
    if (amount === undefined || unit === undefined) throw new RangeError(`"${duration}" is not a duration`);
    return toMs(Number(amount) * (UNITS[unit] ?? 1));
  }
  const ms = Math.ceil(duration);
  if (!(ms >= 0 && ms <= 100_000 * 365 * 86_400_000)) throw new RangeError(`${duration} is not a duration`);
  return ms;
}

/** Where time comes from. Replace it in tests, so that three days pass at once. */
export interface Clock {
  now(): number;
  /** Calls back once after `ms`. Returns a function that calls it off. */
  timer(ms: number, callback: () => void): () => void;
}

/** setTimeout fires at once above this, about 24.8 days. */
const LONGEST_TIMEOUT = 2 ** 31 - 1;

export const systemClock: Clock = {
  now: () => Date.now(),
  timer(ms, callback) {
    let handle: NodeJS.Timeout;
    const arm = (left: number): void => {
      const wait = Math.min(left, LONGEST_TIMEOUT);
      handle = setTimeout(() => (left > wait ? arm(left - wait) : callback()), wait);
    };
    arm(ms);
    return () => clearTimeout(handle);
  },
};

/** A clock that only moves when told to. */
export class ManualClock implements Clock {
  private readonly timers = new Set<{ at: number; callback: () => void }>();

  constructor(private time = Date.UTC(2026, 0, 1)) {}

  now(): number {
    return this.time;
  }

  timer(ms: number, callback: () => void): () => void {
    const timer = { at: this.time + ms, callback };
    this.timers.add(timer);
    return () => void this.timers.delete(timer);
  }

  /** Jumps ahead and fires the timers that are due, earliest first. */
  advance(duration: Duration): void {
    this.time += toMs(duration);
    const due = [...this.timers].filter((timer) => timer.at <= this.time).sort((a, b) => a.at - b.at);
    for (const timer of due) {
      // A timer that fired earlier in this loop may have called this one off.
      if (this.timers.delete(timer)) timer.callback();
    }
  }
}
