import { describe, expect, it } from "vitest";
import { PermanentError, StepError } from "../src/errors.js";
import { MemoryStore } from "../src/memory-store.js";
import { SqliteStore } from "../src/sqlite-store.js";
import type { Store } from "../src/store.js";
import { workflow } from "../src/workflow.js";
import { finish, newFile, setup, turns } from "./helpers.js";

/** Times a step's function ran, by name. */
type Runs = Map<string, number>;

/** Uses everything at once: branches of different length, retries, a caught failure, a race, a sleep and an event. */
const everything = (runs: Runs) =>
  workflow("everything", async (ctx, items: string[]) => {
    const work = (name: string, ticks: number, fail?: (number: number) => Error | undefined) =>
      ctx.step(
        name,
        async ({ number }) => {
          runs.set(name, (runs.get(name) ?? 0) + 1);
          await turns(ticks);
          const error = fail?.(number);
          if (error) throw error;
          return `${name}!`;
        },
        { attempts: 2, backoff: { first: "1m" } },
      );

    const plan = await work("plan", 1);
    const notes = await Promise.all(
      items.map(async (item, i) => {
        const text = await work(`read ${item}`, 6 - i * 2, (n) => (i === 1 && n === 1 ? new Error("busy") : undefined));
        return `${text} ${await work(`note ${item}`, i * 2)}`;
      }),
    );
    const extra = await work("extra", 1, () => new PermanentError("no such page")).catch((error: unknown) =>
      error instanceof StepError ? "none" : Promise.reject(error as Error),
    );
    const [first] = await Promise.all([Promise.race([work("fast", 1), work("slow", 5)]), ctx.sleep("1d")]);
    const answer = await ctx.waitForEvent("approve");
    return { plan, notes, extra, first, answer, end: await work("publish", 1) };
  });

const expected = {
  plan: "plan!",
  notes: ["read a! note a!", "read b! note b!", "read c! note c!"],
  extra: "none",
  first: "fast!",
  answer: "yes",
  end: "publish!",
};

/** A store whose process loses power at its n-th call, just before or just after the change is made. */
function dyingStore(store: Store, dieAt: number, when: "before" | "after") {
  const state = { calls: 0, dead: false };
  const proxy = new Proxy(store, {
    get(target, property) {
      const method = Reflect.get(target, property) as (...args: unknown[]) => unknown;
      return (...args: unknown[]): unknown => {
        if (state.dead) throw new Error("dead");
        const dies = ++state.calls === dieAt;
        if (dies) state.dead = true;
        if (dies && when === "before") throw new Error("dead");
        const result = method.apply(target, args);
        if (dies) throw new Error("dead");
        return result;
      };
    },
  });
  return { proxy, state };
}

async function crashAt(store: Store, points: number[], when: "before" | "after") {
  const env = setup(store);
  const runs: Runs = new Map();
  const job = everything(runs);
  const { id } = env.client.start(job, ["a", "b", "c"]);
  env.client.sendEvent(id, "approve", "yes");

  let calls = 0;
  for (const point of points) {
    const { proxy, state } = dyingStore(store, point, when);
    const worker = env.worker({ workflows: [job], onError: () => {} }, proxy);
    for (let i = 0; i < 10 && !state.dead; i++) {
      await worker.drain().catch(() => {});
      env.clock.advance("1h");
      if (i === 5) env.clock.advance("1d");
    }
    calls = state.calls;
  }
  await finish(env, id, env.worker({ workflows: [job] }));
  return { env, id, job, runs, calls };
}

describe.each([
  ["MemoryStore", () => new MemoryStore()],
  ["SqliteStore", () => new SqliteStore(newFile())],
] as [string, () => Store][])("a crash at every store call, %s", (_, open) => {
  const check = async (points: number[], when: "before" | "after") => {
    const store = open();
    const { env, id, job, runs } = await crashAt(store, points, when);
    const at = `crash ${when} call ${points.join(" and then ")}`;
    expect(await env.client.result(job, id), at).toEqual(expected);

    const log = store.getLog(id);
    for (const call of store.getCalls(id)) {
      const outcomes = log.filter((entry) => entry.seq === call.seq && (entry.type === "done" || entry.type === "failed"));
      expect(outcomes, `${at}: ${call.name}`).toHaveLength(1);
      if (call.kind !== "step") continue;
      // Every extra run is explained by the crash it was cut short by, or by a failed attempt.
      expect(runs.get(call.name), `${at}: ${call.name}`).toBeLessThanOrEqual(1 + call.interruptions + call.failures);
      expect(call.interruptions, `${at}: ${call.name}`).toBeLessThanOrEqual(points.length);
    }
    store.close();
  };

  it("loses nothing and records nothing twice", { timeout: 60_000 }, async () => {
    const store = open();
    const { calls } = await crashAt(store, [Number.POSITIVE_INFINITY], "before");
    store.close();
    expect(calls).toBeGreaterThan(50);
    for (let point = 1; point <= calls; point++) {
      await check([point], "before");
      await check([point], "after");
      await check([point, (point * 7) % calls || 1], "after");
    }
  });
});
