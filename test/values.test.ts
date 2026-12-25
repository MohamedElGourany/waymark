import { describe, expect, it } from "vitest";
import { ManualClock, systemClock, toMs } from "../src/clock.js";
import { SerializationError } from "../src/errors.js";
import { decode, encode } from "../src/json.js";
import { policy } from "../src/retry.js";

describe("encode", () => {
  it("brings back what it stored", () => {
    const shared = { n: 1 };
    const value = { text: "é\u0000\ud800", list: [1, -2.5, null, true], nested: { shared, again: shared } };
    expect(decode(encode(value, "result"))).toEqual(value);
    expect(decode(encode(undefined, "result"))).toBeUndefined();
    expect(decode(encode(null, "result"))).toBeNull();
    expect(decode(encode(Object.create(null), "result"))).toEqual({});
  });

  it("leaves out undefined properties", () => {
    expect(encode({ a: 1, b: undefined }, "result")).toBe('{"a":1}');
  });

  const cycle: Record<string, unknown> = {};
  cycle.self = [cycle];
  class Money {}
  it.each([
    [{ items: [{ when: new Date(0) }] }, "result.items[0].when is a Date"],
    [{ total: Number.NaN }, "result.total is NaN"],
    [[1, undefined], "result[1] is undefined"],
    [new Array(2), "result[0] is undefined"],
    [new Map(), "result is a Map"],
    [new Money(), "result is a Money"],
    [{ run: () => 1 }, "result.run is a function"],
    [10n, "result is a bigint"],
    [cycle, "result.self[0] is a reference back"],
  ])("refuses a value that would come back different: %#", (value, message) => {
    expect(() => encode(value, "result")).toThrow(message);
    expect(() => encode(value, "result")).toThrow(SerializationError);
  });

  it("refuses nesting too deep to store", () => {
    let deep: unknown[] = [];
    for (let i = 0; i < 100_000; i++) deep = [deep];
    expect(() => encode(deep, "result")).toThrow(SerializationError);
  });
});

describe("durations", () => {
  it("reads units", () => {
    expect([toMs(5), toMs("20ms"), toMs("1.5s"), toMs("2m"), toMs("1h"), toMs("3d")]).toEqual([
      5, 20, 1500, 120_000, 3_600_000, 259_200_000,
    ]);
  });

  it.each([-1, Number.NaN, Number.POSITIVE_INFINITY, "3 days", "5", ""])("refuses %j", (value) => {
    expect(() => toMs(value as number)).toThrow(RangeError);
  });
});

describe("clocks", () => {
  it("jumps ahead and fires due timers in order", () => {
    const clock = new ManualClock(0);
    const fired: string[] = [];
    clock.timer(20, () => fired.push("b"));
    const cancelLate = clock.timer(30, () => fired.push("late"));
    clock.timer(10, () => (fired.push("a"), cancelLate()));
    clock.advance(5);
    expect(fired).toEqual([]);
    clock.advance("1d");
    expect(fired).toEqual(["a", "b"]);
    expect(clock.now()).toBe(86_400_005);
  });

  it("does not fire a timer of 60 days at once, as setTimeout does", async () => {
    let fired = false;
    const cancel = systemClock.timer(toMs("60d"), () => (fired = true));
    await new Promise((resolve) => setTimeout(resolve, 20));
    cancel();
    expect(fired).toBe(false);
  });
});

describe("retry policy", () => {
  it("doubles the wait up to the maximum", () => {
    const { delay } = policy({ backoff: { first: "1s", max: "5s", jitter: 0 } });
    expect([1, 2, 3, 4, 5000].map((n) => delay(n, 0.9))).toEqual([1000, 2000, 4000, 5000, 5000]);
  });

  it("takes the jitter off the wait", () => {
    const { delay } = policy({ backoff: { first: 1000, jitter: 0.5 } });
    expect([delay(1, 0), delay(1, 0.5), delay(1, 1)]).toEqual([1000, 750, 500]);
  });

  it("refuses settings that make no sense", () => {
    for (const options of [{ attempts: 0 }, { attempts: 1.5 }, { maxInterruptions: 0 }, { backoff: { jitter: 2 } }, { backoff: { factor: 0.5 } }]) {
      expect(() => policy(options)).toThrow(RangeError);
    }
  });
});
