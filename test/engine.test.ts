import { describe, expect, it, vi } from "vitest";
import { Client } from "../src/client.js";
import {
  EventTimeoutError,
  KeyConflictError,
  PermanentError,
  RunCancelledError,
  RunFailedError,
  StepError,
  StepTimeoutError,
} from "../src/errors.js";
import { MemoryStore } from "../src/memory-store.js";
import { Worker } from "../src/worker.js";
import { type Attempt, type Context, workflow } from "../src/workflow.js";
import { finish, setup, turns, until } from "./helpers.js";

/** Runs until nothing is ready, with a worker that has just started. */
const visit = (env: ReturnType<typeof setup>, ...workflows: Parameters<typeof env.worker>[0]["workflows"]) =>
  env.worker({ workflows }).drain();

describe("steps", () => {
  it("runs each step once and gives back the recorded results after a restart", async () => {
    const env = setup();
    const ran: string[] = [];
    const seen: unknown[] = [];
    const job = workflow("job", async (ctx, input: { topic: string }) => {
      const a = await ctx.step("a", () => (ran.push("a"), { topic: input.topic, note: undefined }));
      const b = await ctx.step("b", async () => void ran.push("b"));
      await ctx.sleep("3d");
      seen.push([a, b]);
      return `${a.topic}!`;
    });
    const { id } = env.client.start(job, { topic: "trams" });
    await visit(env, job);
    expect(env.client.get(id).status).toBe("waiting");
    await visit(env, job);
    env.clock.advance("2d");
    await visit(env, job);
    expect(env.client.get(id).status).toBe("waiting");
    env.clock.advance("1d");
    await visit(env, job);
    expect(await env.client.result(job, id)).toBe("trams!");
    expect(ran).toEqual(["a", "b"]);
    expect(seen).toEqual([[{ topic: "trams" }, undefined]]);
  });

  it("gives live code exactly what a replay would get", async () => {
    const env = setup();
    const seen: unknown[] = [];
    const job = workflow("job", async (ctx) => {
      const value = await ctx.step("a", () => ({ keep: 1, drop: undefined }));
      seen.push(Object.keys(value));
      await ctx.sleep(1);
    });
    const { id } = env.client.start(job, undefined);
    await finish(env, id, env.worker({ workflows: [job] }));
    expect(seen).toEqual([["keep"], ["keep"]]);
  });

  it("keeps the results of parallel branches apart, whatever order they end in", async () => {
    const env = setup();
    const ran: string[] = [];
    const job = workflow("job", async (ctx) => {
      const branch = async (item: number) => {
        const read = await ctx.step("read", async () => (await turns(12 - item * 4), ran.push(`read ${item}`), `r${item}`));
        if (item === 1) await ctx.sleep("1h");
        const summary = await ctx.step("sum", async () => (await turns(item * 3), ran.push(`sum ${item}`), `s(${read})`));
        await ctx.sleep(`${item + 1}m`);
        return summary;
      };
      return Promise.all([0, 1, 2].map(branch));
    });
    const { id } = env.client.start(job, undefined);
    await finish(env, id, env.worker({ workflows: [job] }));
    expect(await env.client.result(job, id)).toEqual(["s(r0)", "s(r1)", "s(r2)"]);
    expect(ran).toHaveLength(6);
    expect(new Set(ran).size).toBe(6);
  });

  it("lets the same branch win a race in every replay, and aborts the rest at the end", async () => {
    const env = setup();
    const winners: string[] = [];
    let signal: AbortSignal | undefined;
    const job = workflow("job", async (ctx) => {
      const slow = ctx.step("slow", async () => (await turns(20), "slow"));
      const quick = ctx.step("quick", async () => (await turns(2), "quick"));
      winners.push(await Promise.race([slow, quick]));
      await slow;
      await ctx.sleep(5);
      const never = ctx.step("never", (attempt) => ((signal = attempt.signal), new Promise<string>(() => {})));
      winners.push(await Promise.race([never, ctx.step("other", async () => (await turns(3), "other"))]));
    });
    const { id } = env.client.start(job, undefined);
    await finish(env, id, env.worker({ workflows: [job] }));
    expect(env.client.get(id).status).toBe("completed");
    expect(winners).toEqual(["quick", "quick", "other"]);
    expect(signal?.aborted).toBe(true);
    expect(env.store.getCalls(id).at(-2)).toMatchObject({ name: "never", status: "abandoned" });
  });

  it("fires a timer while another step is still running", async () => {
    const env = setup();
    const job = workflow("job", async (ctx) =>
      Promise.race([ctx.sleep("1m").then(() => "gave up"), ctx.step("stuck", () => new Promise<string>(() => {}))]),
    );
    const { id } = env.client.start(job, undefined);
    const done = visit(env, job);
    await turns(10);
    expect(env.client.get(id).status).toBe("running");
    env.clock.advance("1m");
    await done;
    expect(await env.client.result(job, id)).toBe("gave up");
  });

  it("refuses names that would garble a terminal", async () => {
    const env = setup();
    const job = workflow("job", async (ctx) => void (await ctx.step("a\u001b[2J", () => 1)));
    const { id } = env.client.start(job, undefined);
    await visit(env, job);
    expect(env.client.get(id).error?.message).toContain("printable");
    expect(() => workflow("", async () => {})).toThrow(TypeError);
  });
});

describe("retries", () => {
  const failing = (ctx: Context, run: (attempt: Attempt) => unknown) =>
    ctx.step("flaky", run, { attempts: 3, backoff: { first: "10s", jitter: 0 } });

  it("waits longer each time, also across restarts, and keeps the idempotency key", async () => {
    const env = setup();
    const attempts: [number, number, string][] = [];
    const start = env.clock.now();
    const job = workflow("job", (ctx) =>
      failing(ctx, ({ number, idempotencyKey }) => {
        attempts.push([number, env.clock.now() - start, idempotencyKey]);
        if (number < 3) throw new Error("overloaded");
        return "ok";
      }),
    );
    const { id } = env.client.start(job, undefined);
    for (let second = 0; second <= 40; second++) {
      await visit(env, job);
      env.clock.advance("1s");
    }
    expect(await env.client.result(job, id)).toBe("ok");
    expect(attempts).toEqual([
      [1, 0, `${id}/0`],
      [2, 10_000, `${id}/0`],
      [3, 30_000, `${id}/0`],
    ]);
  });

  it("gives up after the last attempt, with the same error live and replayed", async () => {
    const env = setup();
    let ran = 0;
    const caught: unknown[] = [];
    const job = workflow("job", async (ctx) => {
      try {
        await failing(ctx, () => {
          throw new RangeError(`no ${++ran}`);
        });
      } catch (error) {
        if (!(error instanceof StepError)) throw error;
        caught.push([error.message, error.attempts, (error.cause as Error).name]);
      }
      await ctx.sleep(1);
      return "went on";
    });
    const { id } = env.client.start(job, undefined);
    await finish(env, id, env.worker({ workflows: [job] }));
    expect(await env.client.result(job, id)).toBe("went on");
    expect(ran).toBe(3);
    const expected = ['Step "flaky" failed after 3 attempts: RangeError: no 3', 3, "RangeError"];
    expect(caught).toEqual([expected, expected]);
  });

  it.each([
    ["a permanent error", () => Promise.reject(new PermanentError("bad input")), "PermanentError: bad input"],
    ["a result that is not JSON", () => new Date(0), "SerializationError: The result of step \"flaky\" is a Date"],
  ])("does not retry %s", async (_, run, message) => {
    const env = setup();
    const step = vi.fn(run);
    const job = workflow("job", (ctx) => failing(ctx, step));
    const { id } = env.client.start(job, undefined);
    await visit(env, job);
    expect(env.client.get(id).error?.message).toContain(`failed after 1 attempt: ${message}`);
    expect(step).toHaveBeenCalledTimes(1);
  });

  it("ends an attempt at its timeout, even one that ignores the signal", async () => {
    const env = setup();
    const signals: AbortSignal[] = [];
    let late: (value: string) => void = () => {};
    const job = workflow("job", (ctx) =>
      ctx.step(
        "slow",
        ({ signal, number }) => {
          signals.push(signal);
          return number === 1 ? new Promise<string>((resolve) => (late = resolve)) : "second";
        },
        { timeout: "5s" },
      ),
    );
    const { id } = env.client.start(job, undefined);
    const done = visit(env, job);
    await turns(5);
    env.clock.advance("5s");
    await done;
    late("first");
    await turns(5);
    expect(signals[0]?.reason).toBeInstanceOf(StepTimeoutError);
    expect(env.store.getCalls(id)).toMatchObject([{ status: "open", failures: 1 }]);
    await finish(env, id, env.worker({ workflows: [job] }));
    expect(await env.client.result(job, id)).toBe("second");
    expect(signals[1]?.aborted).toBe(false);
  });

  it("survives a step that fails before the workflow awaits it", async () => {
    const env = setup();
    const job = workflow("job", async (ctx) => {
      const bad = ctx.step("bad", () => Promise.reject(new PermanentError("no")));
      await ctx.step("good", () => turns(10));
      return bad.catch((error: Error) => error.name);
    });
    const { id } = env.client.start(job, undefined);
    await visit(env, job);
    expect(await env.client.result(job, id)).toBe("StepError");
  });
});

describe("events", () => {
  const approval = workflow("approval", async (ctx) => {
    try {
      return await ctx.waitForEvent("approve", { timeout: "2d" });
    } catch (error) {
      if (error instanceof EventTimeoutError) return `no answer: ${error.message}`;
      throw error;
    }
  });

  it("waits for a person without holding a worker", async () => {
    const env = setup();
    const { id } = env.client.start(approval, undefined);
    await visit(env, approval);
    expect(env.client.get(id)).toMatchObject({ status: "waiting", worker: null });
    env.clock.advance("1d");
    expect(env.client.sendEvent(id, "approve", { by: "Sam" })).toBe(true);
    await visit(env, approval);
    expect(await env.client.result(approval, id)).toEqual({ by: "Sam" });
    expect(env.client.sendEvent(id, "approve")).toBe(false);
  });

  it("keeps an event that arrives before the wait", async () => {
    const env = setup();
    const { id } = env.client.start(approval, undefined);
    env.client.sendEvent(id, "approve");
    await visit(env, approval);
    expect(await env.client.result(approval, id)).toBeNull();
  });

  it("times out, and does not count an event sent too late", async () => {
    const env = setup();
    const { id } = env.client.start(approval, undefined);
    await visit(env, approval);
    env.clock.advance("2d");
    env.client.sendEvent(id, "approve", true);
    await visit(env, approval);
    expect(await env.client.result(approval, id)).toBe('no answer: No "approve" event arrived in time');
  });

  it("counts an event sent in time, even if no worker was there until later", async () => {
    const env = setup();
    const { id } = env.client.start(approval, undefined);
    await visit(env, approval);
    env.client.sendEvent(id, "approve", "yes");
    env.clock.advance("30d");
    await visit(env, approval);
    expect(await env.client.result(approval, id)).toBe("yes");
  });

  it("reaches a run that is busy with another step", async () => {
    const env = setup();
    const job = workflow("job", async (ctx) =>
      Promise.race([ctx.waitForEvent("stop"), ctx.step("endless", () => new Promise(() => {}))]),
    );
    const { id } = env.client.start(job, undefined);
    const done = visit(env, job);
    await turns(5);
    env.client.sendEvent(id, "stop", "stopped");
    env.clock.advance("250ms");
    await done;
    expect(await env.client.result(job, id)).toBe("stopped");
  });
});

describe("starting, cancelling and resuming", () => {
  const echo = workflow("echo", async (_, input: { n: number }) => input.n);

  it("starts once per key", async () => {
    const env = setup();
    const first = env.client.start(echo, { n: 1 }, { key: "order-1" });
    expect(env.client.start(echo, { n: 1 }, { key: "order-1" })).toEqual({ id: first.id, created: false });
    expect(() => env.client.start(echo, { n: 2 }, { key: "order-1" })).toThrow(KeyConflictError);
    expect(env.client.start(echo, { n: 2 }, { key: "order-2" }).created).toBe(true);
    await visit(env, echo);
    expect(env.client.start(echo, { n: 1 }, { key: "order-1" })).toEqual({ id: first.id, created: false });
    expect(env.client.list()).toHaveLength(2);
  });

  it("cancels a running step", async () => {
    const env = setup();
    let signal: AbortSignal | undefined;
    let end: (value: number) => void = () => {};
    const after = vi.fn();
    const job = workflow("job", async (ctx) => {
      await ctx.step("long", (attempt) => ((signal = attempt.signal), new Promise<number>((resolve) => (end = resolve))));
      await ctx.step("after", after);
    });
    const { id } = env.client.start(job, undefined);
    const done = visit(env, job);
    await turns(5);
    expect(env.client.cancel(id)).toBe(true);
    expect(signal?.aborted).toBe(false);
    env.clock.advance("250ms");
    await done;
    expect(signal?.aborted).toBe(true);
    end(1);
    await turns(5);
    expect(env.store.getCalls(id)).toMatchObject([{ status: "abandoned", result: null }]);
    expect(after).not.toHaveBeenCalled();
    expect(env.client.cancel(id)).toBe(false);
    await expect(env.client.result(job, id)).rejects.toThrow(RunCancelledError);
  });

  it("continues a failed run without paying for finished steps again", async () => {
    const env = setup();
    const paid = vi.fn(() => "draft");
    let credit = false;
    const job = workflow("job", async (ctx) => {
      const draft = await ctx.step("draft", paid);
      return ctx.step("polish", () => {
        if (!credit) throw new Error("out of credit");
        return `${draft}, polished`;
      });
    });
    const { id } = env.client.start(job, undefined);
    await finish(env, id, env.worker({ workflows: [job] }));
    await expect(env.client.result(job, id)).rejects.toThrow(RunFailedError);
    await expect(env.client.result(job, id)).rejects.toThrow("out of credit");
    credit = true;
    env.client.resume(id);
    await visit(env, job);
    expect(await env.client.result(job, id)).toBe("draft, polished");
    expect(paid).toHaveBeenCalledTimes(1);
  });

  it("continues after a bug in the workflow itself was fixed", async () => {
    const env = setup();
    const paid = vi.fn(() => ["a"]);
    const version = (pick: (list: string[]) => string) =>
      workflow("job", async (ctx) => pick(await ctx.step("list", paid)).toUpperCase());
    const broken = version((list) => list[1] as string);
    const { id } = env.client.start(broken, undefined);
    await visit(env, broken);
    expect(env.client.get(id).error).toMatchObject({ name: "TypeError" });
    const fixed = version((list) => list[0] ?? "");
    env.client.resume(id);
    await visit(env, fixed);
    expect(await env.client.result(fixed, id)).toBe("A");
    expect(paid).toHaveBeenCalledTimes(1);
  });

  it("stops waiting for a result when asked to", async () => {
    const env = setup();
    const { id } = env.client.start(echo, { n: 1 });
    const stop = new AbortController();
    const waiting = env.client.result(echo, id, { signal: stop.signal });
    stop.abort(new Error("enough"));
    await expect(waiting).rejects.toThrow("enough");
  });
});

describe("code that changed", () => {
  type Body = (ctx: Context) => Promise<unknown>;
  const step = (ctx: Context, name: string) => ctx.step(name, () => name);
  const original: Body = async (ctx) => {
    await step(ctx, "plan");
    await step(ctx, "search");
    await ctx.sleep("1h");
    await step(ctx, "write");
  };

  it.each<[string, Body, string]>([
    ["a renamed step", async (ctx) => (await step(ctx, "plan"), await step(ctx, "fetch")), 'Call 2 was step "search", and now it is step "fetch"'],
    ["a new first step", async (ctx) => (await step(ctx, "check"), original(ctx)), 'Call 1 was step "plan", and now it is step "check"'],
    ["another kind of call", async (ctx) => (await step(ctx, "plan"), ctx.waitForEvent("search")), 'now it is a wait for event "search"'],
    ["a removed step", async (ctx) => (await step(ctx, "plan"), await ctx.sleep("1h")), "now it is a sleep"],
    ["an earlier end", async (ctx) => void (await step(ctx, "plan")), "now the workflow ends before it"],
    ["an earlier error", async (ctx) => (await step(ctx, "plan"), Promise.reject(new Error("oops"))), "fails before it with Error: oops"],
  ])("stops at %s, and goes on with the old code", async (_, changed, message) => {
    const env = setup();
    const old = workflow("job", original);
    const { id } = env.client.start(old, undefined);
    await visit(env, old);
    const before = env.store.getCalls(id);
    env.clock.advance("1h");
    await visit(env, workflow("job", changed));

    expect(env.client.get(id)).toMatchObject({ status: "failed", error: { name: "NonDeterminismError" } });
    expect(env.client.get(id).error?.message).toContain(message);
    const kept = (calls: typeof before) => calls.map(({ name, result, position }) => ({ name, result, position }));
    expect(kept(env.store.getCalls(id))).toEqual(kept(before));

    env.client.resume(id);
    await visit(env, old);
    expect(env.client.get(id).status).toBe("completed");
  });

  it("notices steps that used to run in parallel", async () => {
    const env = setup();
    const both = workflow("job", async (ctx) => {
      await Promise.all([ctx.step("a", () => turns(9)), ctx.step("b", () => 1)]);
      await ctx.sleep(1);
    });
    const { id } = env.client.start(both, undefined);
    await visit(env, both);
    env.clock.advance(1);
    const oneByOne = workflow("job", async (ctx) => (await ctx.step("a", () => 1), void (await ctx.step("b", () => 1))));
    await visit(env, oneByOne);
    expect(env.client.get(id).error?.message).toContain("does not get to it in time");
  });

  it("notices a missing wait before it goes on waiting", async () => {
    const env = setup();
    const both = workflow("job", async (ctx) => void (await Promise.all([ctx.sleep("1d"), ctx.waitForEvent("stop")])));
    const { id } = env.client.start(both, undefined);
    await visit(env, both);
    env.client.sendEvent(id, "other");
    await visit(env, workflow("job", (ctx) => ctx.sleep("1d")));
    expect(env.client.get(id).error?.message).toContain('Call 2 was a wait for event "stop"');
  });

  it("allows new steps after the recorded ones", async () => {
    const env = setup();
    const old = workflow("job", original);
    const { id } = env.client.start(old, undefined);
    await visit(env, old);
    env.clock.advance("1h");
    const longer = workflow("job", async (ctx) => (await original(ctx), await step(ctx, "publish")));
    await visit(env, longer);
    expect(await env.client.result(longer, id)).toBe("publish");
  });

  it.each<[string, Body]>([
    ["a timer", async (ctx) => (await new Promise((resolve) => setTimeout(resolve, 5)), step(ctx, "a"))],
    ["a step inside a step", async (ctx) => ctx.step("outer", () => step(ctx, "a"))],
  ])("refuses %s in the workflow the first time it runs", async (_, body) => {
    const env = setup();
    const job = workflow("job", body);
    const { id } = env.client.start(job, undefined);
    await visit(env, job);
    expect(env.client.get(id).error).toMatchObject({ name: "NonDeterminismError" });
    expect(env.client.get(id).error?.message).toContain('got to step "a" after waiting for something other than ctx');
  });

  it("cannot be hidden by the workflow's own error handling", async () => {
    const env = setup();
    const old = workflow("job", original);
    const { id } = env.client.start(old, undefined);
    await visit(env, old);
    env.clock.advance("1h");
    const sloppy = workflow("job", async (ctx) => step(ctx, "other").catch(() => "ignored"));
    await visit(env, sloppy);
    expect(env.client.get(id).error?.name).toBe("NonDeterminismError");
  });
});

describe("workers", () => {
  it("hands a run over when a worker goes silent, and drops what the old one returns", async () => {
    const env = setup();
    const ends: ((value: string) => void)[] = [];
    const signals: AbortSignal[] = [];
    const job = workflow("job", (ctx) =>
      ctx.step("work", ({ signal }) => (signals.push(signal), new Promise<string>((resolve) => ends.push(resolve)))),
    );
    const { id } = env.client.start(job, undefined);
    // The first worker has its own clock, which stands still, as if the process were frozen.
    const frozen = setup(env.store);
    const first = frozen.worker({ workflows: [job], name: "first" }).drain();
    await turns(5);
    env.clock.advance("30s");
    const second = env.worker({ workflows: [job], name: "second" }).drain();
    await turns(5);
    expect(env.client.get(id)).toMatchObject({ worker: "second", token: 2 });

    ends[0]?.("from first");
    await first;
    expect(env.store.getCalls(id)).toMatchObject([{ status: "running", result: null, starts: 2, interruptions: 1 }]);
    ends[1]?.("from second");
    await second;
    expect(await env.client.result(job, id)).toBe("from second");
  });

  it("keeps the lease of a long step", async () => {
    const env = setup();
    let end: () => void = () => {};
    const job = workflow("job", (ctx) => ctx.step("long", () => new Promise<void>((resolve) => (end = resolve))));
    const { id } = env.client.start(job, undefined);
    const done = visit(env, job);
    for (let i = 0; i < 10; i++) {
      await turns(3);
      env.clock.advance("20s");
    }
    await turns(3);
    await env.worker({ workflows: [job] }).drain();
    end();
    await done;
    expect(env.client.get(id)).toMatchObject({ status: "completed", token: 1 });
  });

  it("gives up on a step that keeps killing its worker", async () => {
    const env = setup();
    const job = workflow("job", (ctx) => ctx.step("poison", () => new Promise(() => {}), { maxInterruptions: 3 }));
    const { id } = env.client.start(job, undefined);
    for (let i = 0; i < 4; i++) {
      // Each of these workers freezes in the middle of the step.
      const frozen = setup(env.store);
      frozen.clock.advance(env.clock.now() - frozen.clock.now());
      void frozen.worker({ workflows: [job] }).drain();
      await turns(5);
      env.clock.advance("30s");
    }
    expect(env.client.get(id).error?.message).toContain("it was cut short by a crash or a shutdown 3 times");
  });

  it("finishes the step under way when stopped, and gives the run back", async () => {
    const env = setup();
    const job = workflow("job", async (ctx) => {
      await ctx.step("a", () => turns(10));
      await ctx.step("b", () => 1);
    });
    const { id } = env.client.start(job, undefined);
    const first = env.worker({ workflows: [job] });
    first.start();
    await turns(5);
    await first.stop();
    expect(env.client.get(id)).toMatchObject({ status: "queued", worker: null });
    expect(env.store.getCalls(id)[0]).toMatchObject({ name: "a", status: "done" });
    expect(() => first.start()).toThrow("stopped");
    await visit(env, job);
    expect(env.client.get(id).status).toBe("completed");
    expect(env.store.getCalls(id).map((call) => call.starts)).toEqual([1, 1]);
  });

  it("aborts a step that takes longer than the grace period, without counting a failure", async () => {
    const env = setup();
    let signal: AbortSignal | undefined;
    const job = workflow("job", (ctx) =>
      ctx.step("slow", (attempt) => (attempt.number > 1 ? "ok" : ((signal = attempt.signal), new Promise(() => {}))), {
        attempts: 1,
      }),
    );
    const { id } = env.client.start(job, undefined);
    const first = env.worker({ workflows: [job] });
    first.start();
    await turns(5);
    const stopped = first.stop({ grace: "2s" });
    await turns(5);
    expect(signal?.aborted).toBe(false);
    env.clock.advance("2s");
    await stopped;
    expect(signal?.aborted).toBe(true);
    await visit(env, job);
    expect(await env.client.result(job, id)).toBe("ok");
  });

  it("never runs a step twice that allows one attempt and one interruption", async () => {
    const env = setup();
    const send = vi.fn(() => new Promise(() => {}));
    const job = workflow("job", (ctx) => ctx.step("send", send, { attempts: 1, maxInterruptions: 1 }));
    const { id } = env.client.start(job, undefined);
    const first = env.worker({ workflows: [job] });
    first.start();
    await turns(5);
    const stopped = first.stop({ grace: 0 });
    env.clock.advance(1);
    await stopped;
    await visit(env, job);
    expect(env.client.get(id).error?.message).toContain("cut short");
    expect(send).toHaveBeenCalledTimes(1);
  });

  it("works on no more runs at once than allowed, and only on workflows it knows", async () => {
    const env = setup();
    let [now, most] = [0, 0];
    const job = workflow("job", (ctx) =>
      ctx.step("work", async () => {
        most = Math.max(most, ++now);
        await turns(4);
        now--;
      }),
    );
    const other = workflow("other", async () => {});
    for (let i = 0; i < 7; i++) env.client.start(job, undefined);
    const foreign = env.client.start(other, undefined);
    await env.worker({ workflows: [job], concurrency: 3 }).drain();
    expect(most).toBe(3);
    expect(env.client.list({ status: "completed" })).toHaveLength(7);
    expect(env.client.get(foreign.id).status).toBe("queued");
  });

  it("reports a failing store and leaves the run for later", async () => {
    class FullDisk extends MemoryStore {
      full = false;
      override settle(...args: Parameters<MemoryStore["settle"]>): number {
        if (this.full) throw new Error("disk is full");
        return super.settle(...args);
      }
    }
    const store = new FullDisk();
    const env = setup(store);
    const job = workflow("job", (ctx) => ctx.step("a", () => "ok"));
    const { id } = env.client.start(job, undefined);
    const errors: unknown[] = [];
    store.full = true;
    await env.worker({ workflows: [job], onError: (error) => errors.push(error) }).drain();
    expect(errors).toEqual([new Error("disk is full")]);
    expect(env.client.get(id).status).toBe("running");
    store.full = false;
    await finish(env, id, env.worker({ workflows: [job] }));
    expect(await env.client.result(job, id)).toBe("ok");
  });

  it("works with the real clock", async () => {
    const { store } = setup();
    const client = new Client(store);
    const job = workflow("job", async (ctx) => {
      await ctx.sleep(20);
      return ctx.step("a", ({ number }) => (number === 1 ? Promise.reject(new Error("once")) : number), {
        backoff: { first: 5 },
      });
    });
    const worker = new Worker(store, { workflows: [job], poll: "5ms" });
    worker.start();
    const { id } = client.start(job, undefined);
    expect(await client.result(job, id, { poll: 5 })).toBe(2);
    await until(() => client.get(id).status === "completed");
    await worker.stop();
  });
});
