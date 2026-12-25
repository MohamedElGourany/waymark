import { mkdtempSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { LeaseLostError, RunNotFoundError } from "../src/errors.js";
import { MemoryStore } from "../src/memory-store.js";
import { SqliteStore } from "../src/sqlite-store.js";
import type { Claim, Lease, NewCall, Store } from "../src/store.js";

const newFile = () => join(mkdtempSync(join(tmpdir(), "waymark-")), "jobs.db");

const kinds: [string, () => Store][] = [
  ["MemoryStore", () => new MemoryStore()],
  ["SqliteStore", () => new SqliteStore(newFile())],
];

const boom = { name: "Error", message: "boom" };
const call = (seq: number, changes: Partial<NewCall> = {}): NewCall => ({
  seq,
  kind: "step",
  name: `s${seq}`,
  after: 0,
  wakeAt: null,
  ...changes,
});

/** The contract every store has to keep. */
describe.each(kinds)("%s", (_, open) => {
  let store: Store;
  beforeEach(() => {
    store = open();
  });
  afterEach(() => store.close());

  const create = (id: string, at = 0, key: string | null = null, workflow = "w") =>
    store.createRun({ id, workflow, key, input: '{"n":1}' }, at);
  const claim = (at: number, worker = "a", leaseMs = 100): Claim | undefined =>
    store.claim({ workflows: ["w"], worker, at, leaseMs });
  const hold = (at = 0, worker = "a"): Lease => {
    const run = claim(at, worker)?.run;
    if (!run) throw new Error("nothing to claim");
    return { runId: run.id, token: run.token };
  };
  const status = (id = "r") => store.getRun(id)?.status;

  describe("creating", () => {
    it("queues a new run", () => {
      const { run, created } = create("r", 5);
      expect(created).toBe(true);
      expect(run).toEqual({
        id: "r",
        workflow: "w",
        key: null,
        status: "queued",
        input: '{"n":1}',
        output: null,
        error: null,
        createdAt: 5,
        finishedAt: null,
        readyAt: 5,
        worker: null,
        token: 0,
      });
      expect(store.getRun("r")).toEqual(run);
      expect(store.getRun("other")).toBeUndefined();
    });

    it("returns the run that has the key already", () => {
      create("r", 0, "monday");
      expect(create("r2", 1, "monday")).toMatchObject({ created: false, run: { id: "r" } });
      expect(create("r3", 1, "monday", "other").created).toBe(true);
      expect(create("r4", 1, null).created).toBe(true);
      expect(create("r5", 1, null).created).toBe(true);
      expect(store.getRun("r2")).toBeUndefined();
    });

    it("lists the newest first and filters", () => {
      create("a", 1);
      create("b", 3, null, "other");
      create("c", 2);
      expect(store.listRuns().map((run) => run.id)).toEqual(["b", "c", "a"]);
      expect(store.listRuns({ workflow: "w" }).map((run) => run.id)).toEqual(["c", "a"]);
      store.cancel("a", 4);
      expect(store.listRuns({ status: "cancelled" }).map((run) => run.id)).toEqual(["a"]);
      expect(store.listRuns({ limit: 1 }).map((run) => run.id)).toEqual(["b"]);
    });
  });

  describe("claiming", () => {
    it("hands out each run once, longest ready first, and only known workflows", () => {
      create("late", 9);
      create("early", 3);
      create("foreign", 1, null, "other");
      expect(claim(2)).toBeUndefined();
      expect(claim(10)?.run).toMatchObject({ id: "early", status: "running", worker: "a", token: 1, readyAt: 110 });
      expect(claim(10)?.run.id).toBe("late");
      expect(claim(10)).toBeUndefined();
    });

    it("hands the run over when the lease ends, and shuts the old worker out", () => {
      create("r");
      const old = hold(0, "a");
      store.addCall(old, call(0), 0);
      store.startAttempt(old, 0, 0);
      store.renew(old, 150);
      expect(claim(149, "b")).toBeUndefined();

      const next = claim(150, "b");
      expect(next?.run).toMatchObject({ worker: "b", token: 2 });
      expect(next?.calls).toMatchObject([{ status: "open", starts: 1, crashes: 1 }]);

      const refused: (() => unknown)[] = [
        () => store.verify(old),
        () => store.renew(old, 999),
        () => store.release(old, 151),
        () => store.park(old, null, 151),
        () => store.addCall(old, call(1), 151),
        () => store.startAttempt(old, 0, 151),
        () => store.retryLater(old, 0, boom, 200, 151),
        () => store.settle(old, 0, { ok: true, value: "1" }, 151),
        () => store.takeEvent(old, 0, 151),
        () => store.finish(old, { ok: true, value: "1" }, 151),
      ];
      const before = [store.getRun("r"), store.getCalls("r"), store.getLog("r")];
      for (const write of refused) expect(write).toThrow(LeaseLostError);
      expect([store.getRun("r"), store.getCalls("r"), store.getLog("r")]).toEqual(before);
    });

    it("does not count a clean release as a crash", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0), 0);
      store.startAttempt(lease, 0, 0);
      store.release(lease, 7);
      expect(() => store.verify(lease)).toThrow(LeaseLostError);
      expect(claim(7, "b")?.calls).toMatchObject([{ status: "open", starts: 1, crashes: 0 }]);
    });
  });

  describe("calls", () => {
    it("records an outcome once and numbers outcomes in order", () => {
      create("r");
      const lease = hold();
      for (const seq of [0, 1, 2]) store.addCall(lease, call(seq), 0);
      expect(store.startAttempt(lease, 2, 1)).toBe(1);
      expect(store.settle(lease, 2, { ok: true, value: '"two"' }, 2)).toBe(0);
      expect(store.settle(lease, 0, { ok: false, error: { ...boom, stack: "at x" } }, 3)).toBe(1);
      expect(store.settle(lease, 1, { ok: true, value: null }, 3)).toBe(2);
      for (const seq of [0, 1, 2]) {
        expect(() => store.settle(lease, seq, { ok: true, value: '"again"' }, 4)).toThrow("not open");
        expect(() => store.startAttempt(lease, seq, 4)).toThrow("not open");
        expect(() => store.retryLater(lease, seq, boom, 9, 4)).toThrow("not open");
      }
      expect(store.getCalls("r")).toMatchObject([
        { seq: 0, status: "failed", position: 1, error: { ...boom, stack: "at x" }, result: null },
        { seq: 1, status: "done", position: 2, result: null, error: null },
        { seq: 2, status: "done", position: 0, result: '"two"', starts: 1 },
      ]);
    });

    it("refuses a call that skips or repeats a number", () => {
      create("r");
      const lease = hold();
      expect(() => store.addCall(lease, call(1), 0)).toThrow();
      store.addCall(lease, call(0), 0);
      expect(() => store.addCall(lease, call(0), 0)).toThrow();
      expect(store.getCalls("r")).toHaveLength(1);
    });

    it("keeps the retry state", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0), 0);
      store.startAttempt(lease, 0, 1);
      store.retryLater(lease, 0, boom, 50, 2);
      expect(store.getCalls("r")).toMatchObject([{ status: "open", wakeAt: 50, starts: 1, failures: 1, crashes: 0 }]);
      expect(store.startAttempt(lease, 0, 50)).toBe(2);
      expect(store.getCalls("r")).toMatchObject([{ status: "running", wakeAt: null, starts: 2, failures: 1 }]);
    });
  });

  describe("waiting", () => {
    it("wakes a parked run at its time", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0, { kind: "sleep", wakeAt: 5000 }), 0);
      store.park(lease, 5000, 1);
      expect(store.getRun("r")).toMatchObject({ status: "waiting", worker: null, readyAt: 5000 });
      expect(claim(4999)).toBeUndefined();
      expect(claim(5000)?.run.token).toBe(2);
    });

    it("wakes a parked run when an event arrives", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0, { kind: "event", name: "ok" }), 0);
      store.park(lease, null, 1);
      expect(claim(1e9)).toBeUndefined();
      expect(store.sendEvent("r", "ok", "true", 20)).toBe(true);
      const again = hold(20);
      expect(store.takeEvent(again, 0, 20)).toEqual({ value: "true", position: 0 });
    });

    it("does not lose an event that arrives just before parking", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0, { kind: "event", name: "ok", wakeAt: 5000 }), 0);
      expect(store.takeEvent(lease, 0, 1)).toBeUndefined();
      store.sendEvent("r", "ok", "true", 2);
      store.park(lease, 5000, 3);
      expect(store.getRun("r")?.readyAt).toBe(3);
    });

    it("does not wake for an event nobody waits for", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0, { kind: "event", name: "ok" }), 0);
      store.sendEvent("r", "other", "true", 2);
      store.park(lease, null, 3);
      expect(store.getRun("r")?.readyAt).toBeNull();
    });

    it("uses each event once, oldest first, and none sent after the deadline", () => {
      create("r");
      store.sendEvent("r", "ok", "1", 1);
      store.sendEvent("r", "ok", "2", 2);
      store.sendEvent("r", "ok", "3", 30);
      const lease = hold(30);
      for (const seq of [0, 1, 2]) store.addCall(lease, call(seq, { kind: "event", name: "ok", wakeAt: 30 }), 30);
      expect(store.takeEvent(lease, 0, 40)?.value).toBe("1");
      expect(store.takeEvent(lease, 1, 40)?.value).toBe("2");
      expect(store.takeEvent(lease, 2, 40)).toBeUndefined();
      expect(() => store.takeEvent(lease, 0, 40)).toThrow("not open");
    });
  });

  describe("ending", () => {
    it.each([
      [{ ok: true, value: '"out"' } as const, { status: "completed", output: '"out"', error: null }],
      [{ ok: false, error: { ...boom, seq: 0 } } as const, { status: "failed", output: null, error: { ...boom, seq: 0 } }],
    ])("finishes and gives up open calls: %#", (outcome, expected) => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0), 0);
      store.addCall(lease, call(1), 0);
      store.settle(lease, 0, { ok: true, value: "1" }, 1);
      store.startAttempt(lease, 1, 1);
      store.finish(lease, outcome, 9);
      expect(store.getRun("r")).toMatchObject({ ...expected, finishedAt: 9, readyAt: null, worker: null });
      expect(store.getCalls("r").map((c) => c.status)).toEqual(["done", "abandoned"]);
      expect(claim(1e9)).toBeUndefined();
      expect(() => store.settle(lease, 1, { ok: true, value: "1" }, 10)).toThrow(LeaseLostError);
      expect(store.cancel("r", 10)).toBe(false);
      expect(store.sendEvent("r", "ok", "1", 10)).toBe(false);
    });

    it("cancels a run while a worker holds it", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0), 0);
      expect(store.cancel("r", 5)).toBe(true);
      expect(status()).toBe("cancelled");
      expect(() => store.settle(lease, 0, { ok: true, value: "1" }, 6)).toThrow(LeaseLostError);
      expect(claim(1e9)).toBeUndefined();
    });

    it("says so when a run does not exist", () => {
      expect(() => store.cancel("nope", 0)).toThrow(RunNotFoundError);
      expect(() => store.sendEvent("nope", "ok", null, 0)).toThrow(RunNotFoundError);
      expect(() => store.resume("nope", 0)).toThrow(RunNotFoundError);
    });
  });

  describe("resuming", () => {
    it("reopens the failed step and keeps finished ones", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0), 0);
      store.settle(lease, 0, { ok: true, value: '"paid"' }, 1);
      store.addCall(lease, call(1, { after: 1 }), 1);
      store.addCall(lease, call(2, { after: 1 }), 1);
      store.startAttempt(lease, 1, 1);
      store.settle(lease, 1, { ok: false, error: boom }, 2);
      store.finish(lease, { ok: false, error: { ...boom, seq: 1 } }, 3);
      store.resume("r", 10);
      const next = claim(10);
      expect(next?.run).toMatchObject({ error: null, finishedAt: null, token: 2 });
      expect(next?.calls).toMatchObject([
        { status: "done", position: 0, result: '"paid"' },
        { status: "open", position: null, error: null, failures: 0 },
        { status: "open" },
      ]);
      expect(store.settle({ runId: "r", token: 2 }, 1, { ok: true, value: "1" }, 11)).toBe(1);
    });

    it("refuses when the workflow already reacted to the failure", () => {
      create("r");
      const lease = hold();
      store.addCall(lease, call(0), 0);
      store.settle(lease, 0, { ok: false, error: boom }, 1);
      store.addCall(lease, call(1, { name: "clean up", after: 1 }), 1);
      store.settle(lease, 1, { ok: true, value: null }, 2);
      store.finish(lease, { ok: false, error: { ...boom, seq: 0 } }, 3);
      expect(() => store.resume("r", 10)).toThrow('went on after step "s0" failed');
      expect(status()).toBe("failed");
    });

    it("refuses runs that have not failed", () => {
      create("r");
      expect(() => store.resume("r", 1)).toThrow("only failed runs");
    });
  });

  it("logs what happened, in order", () => {
    create("r", 0);
    const lease = hold(1);
    store.addCall(lease, call(0), 1);
    store.startAttempt(lease, 0, 1);
    store.retryLater(lease, 0, boom, 5, 2);
    store.startAttempt(lease, 0, 5);
    const next = hold(200, "b");
    store.settle(next, 0, { ok: true, value: "1" }, 201);
    store.finish(next, { ok: true, value: null }, 202);
    expect(store.getLog("r")).toEqual([
      { at: 0, type: "created", seq: null, detail: {} },
      { at: 1, type: "claimed", seq: null, detail: { worker: "a" } },
      { at: 1, type: "started", seq: 0, detail: { attempt: 1 } },
      { at: 2, type: "retry", seq: 0, detail: { error: boom, until: 5 } },
      { at: 5, type: "started", seq: 0, detail: { attempt: 2 } },
      { at: 200, type: "claimed", seq: null, detail: { worker: "b", lostBy: "a" } },
      { at: 201, type: "done", seq: 0, detail: {} },
      { at: 202, type: "run_completed", seq: null, detail: {} },
    ]);
  });
});

describe("SqliteStore files", () => {
  it("keeps everything when closed and opened again", () => {
    const file = newFile();
    const first = new SqliteStore(file);
    first.createRun({ id: "r", workflow: "w", key: "k", input: '"é\\u0000"' }, 1);
    const before = [first.getRun("r"), first.getLog("r")];
    first.close();
    first.close();
    const second = new SqliteStore(file);
    expect([second.getRun("r"), second.getLog("r")]).toEqual(before);
    second.close();
  });

  it("lets two connections compete for one run", () => {
    const file = newFile();
    const [a, b] = [new SqliteStore(file), new SqliteStore(file)];
    a.createRun({ id: "r", workflow: "w", key: null, input: null }, 0);
    const options = { workflows: ["w"], at: 0, leaseMs: 100 };
    expect(a.claim({ ...options, worker: "a" })?.run.token).toBe(1);
    expect(b.claim({ ...options, worker: "b" })).toBeUndefined();
    a.close();
    b.close();
  });

  it("creates a file only its owner can read", () => {
    const file = newFile();
    new SqliteStore(file).close();
    expect(statSync(file).mode & 0o077).toBe(0);
  });

  it("does not touch a database of another program or a newer version", () => {
    const foreign = newFile();
    const db = new DatabaseSync(foreign);
    db.exec("CREATE TABLE customers (id INTEGER)");
    expect(() => new SqliteStore(foreign)).toThrow("database of something else");
    db.exec("PRAGMA user_version = 7");
    expect(() => new SqliteStore(foreign)).toThrow("format 7");
    expect(db.prepare("PRAGMA journal_mode").get()).toEqual({ journal_mode: "delete" });
    db.close();
  });
});
