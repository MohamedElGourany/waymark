import { type ChildProcess, spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, readFileSync } from "node:fs";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { afterEach, describe, expect, it } from "vitest";
import { Client } from "../src/client.js";
import { isFinished } from "../src/store.js";
import { SqliteStore } from "../src/sqlite-store.js";
import { workflow } from "../src/workflow.js";
import { newFile, until } from "./helpers.js";

/** Real processes to kill. `WAYMARK_KILLS=1000 npm run test:kill` runs it for longer. */
const KILLS = Number(process.env.WAYMARK_KILLS ?? 40);
const WORKERS = 3;

interface Output {
  plan: string;
  branches: [string, string][];
  go: { run: number };
  last: string;
  end: string;
}
interface Execution {
  run: string;
  seq: number;
  nonce: string;
  repeated: boolean;
}

const children = new Set<ChildProcess>();
/** Whether killed workers are still replaced. Ends with the test, also if it fails. */
let replacing = false;
afterEach(async () => {
  replacing = false;
  for (const child of children) child.kill("SIGKILL");
  await until(() => children.size === 0);
});

function launch(file: string, chance: number): ChildProcess {
  const script = fileURLToPath(new URL("fixtures/worker.mjs", import.meta.url));
  const child = spawn(process.execPath, ["--no-warnings", script, file, `${file}.executions`, String(chance)], {
    stdio: ["ignore", "ignore", "inherit"],
  });
  children.add(child);
  child.on("exit", () => children.delete(child));
  return child;
}

function open() {
  const file = newFile();
  const store = new SqliteStore(file);
  // Triggers watch the table from inside SQLite, so the check does not rely on the code it checks.
  const audit = new DatabaseSync(file);
  audit.exec(`
    PRAGMA busy_timeout = 10000;
    CREATE TABLE commits (id INTEGER PRIMARY KEY, run_id TEXT, seq INTEGER, result TEXT, again INTEGER);
    CREATE TRIGGER first AFTER UPDATE ON calls WHEN NEW.position IS NOT NULL AND OLD.position IS NULL
      BEGIN INSERT INTO commits (run_id, seq, result, again) VALUES (NEW.run_id, NEW.seq, NEW.result, 0); END;
    CREATE TRIGGER again AFTER UPDATE ON calls WHEN OLD.position IS NOT NULL
      BEGIN INSERT INTO commits (run_id, seq, result, again) VALUES (NEW.run_id, NEW.seq, NEW.result, 1); END;
    CREATE TRIGGER gone AFTER DELETE ON calls
      BEGIN INSERT INTO commits (run_id, seq, result, again) VALUES (OLD.run_id, OLD.seq, OLD.result, 1); END;
  `);
  const executions = (): Execution[] =>
    existsSync(`${file}.executions`)
      ? readFileSync(`${file}.executions`, "utf8")
          .trim()
          .split("\n")
          .map((line) => JSON.parse(line) as Execution)
      : [];
  return { file, store, audit, executions, client: new Client(store) };
}

const chaos = workflow<string[], Output>("chaos", () => Promise.reject(new Error("runs in the worker processes")));
const items = ["a", "b", "c", "d"];

describe("processes killed with SIGKILL", () => {
  it(`survives ${KILLS} kills with ${WORKERS} workers competing`, { timeout: 60_000 + KILLS * 2000 }, async () => {
    const { file, store, audit, executions, client } = open();
    const runs: string[] = [];
    let kills = 0;
    replacing = true;

    const slot = async (): Promise<void> => {
      while (replacing) {
        const child = launch(file, kills < KILLS ? 0.002 : 0);
        const exit = once(child, "exit") as Promise<[number | null, string | null]>;
        // The other source of kills, at any moment rather than at a statement.
        if (kills < KILLS) void sleep(100 + Math.random() * 1200).then(() => child.kill("SIGKILL"));
        const [code, signal] = await exit;
        if (signal === "SIGKILL") kills++;
        else if (replacing) throw new Error(`A worker ended by itself, with code ${code}`);
      }
    };
    const slots = Promise.all(Array.from({ length: WORKERS }, slot));

    const unfinished = () => runs.filter((id) => !isFinished(client.get(id).status));
    const feed = async (): Promise<void> => {
      while (kills < KILLS || unfinished().length > 0) {
        while (kills < KILLS && unfinished().length < 8) {
          const { id } = client.start(chaos, items);
          const run = runs.push(id);
          void sleep(Math.random() * 400).then(() => client.sendEvent(id, "go", { run }));
        }
        await sleep(20);
      }
      replacing = false;
      for (const child of children) child.kill("SIGTERM");
    };
    await Promise.all([slots, feed()]);

    const ran = executions();
    let takeovers = 0;
    let settled = 0;
    for (const [index, id] of runs.entries()) {
      const run = client.get(id);
      expect(run, `run ${id}`).toMatchObject({ status: "completed", error: null });
      const calls = store.getCalls(id);
      const commits = audit.prepare("SELECT seq, result, again FROM commits WHERE run_id = ? ORDER BY seq").all(id);

      // Each outcome was written exactly once, was never touched again, and is still there.
      expect(commits).toEqual(calls.map(({ seq, result }) => ({ seq, result, again: 0 })));
      settled += calls.length;

      // Each result came from a real execution of that same step.
      const result = (seq: number): unknown => JSON.parse(calls[seq]?.result ?? "null");
      for (const call of calls.filter(({ kind }) => kind === "step")) {
        const nonces = ran.filter((e) => e.run === id && e.seq === call.seq).map((e) => e.nonce);
        expect(nonces).toContain(result(call.seq));
        // Fewer is possible: killed after the attempt was counted and before it did anything.
        expect(nonces.length).toBeLessThanOrEqual(call.starts);
      }

      // The output is made of the recorded results, and no branch got the result of another.
      const output = JSON.parse(run.output ?? "null") as Output;
      expect(output.go).toEqual({ run: index + 1 });
      output.branches.forEach(([read, note], i) => {
        expect(read.split("/")[0]).toBe(items[i]);
        expect(note.split("/")[0]).toBe(items[i]);
      });
      const used = [output.plan, ...output.branches.flat(), output.last, output.end];
      expect(used.toSorted()).toEqual(
        calls.filter(({ kind }) => kind === "step").map(({ seq }) => result(seq)).toSorted(),
      );
      takeovers += store.getLog(id).filter((entry) => entry.detail.lostBy !== undefined).length;
    }

    // No step ran again after its result was recorded.
    expect(ran.filter((execution) => execution.repeated)).toEqual([]);
    expect(kills).toBeGreaterThanOrEqual(KILLS);
    expect(takeovers).toBeGreaterThan(0);
    expect(audit.prepare("PRAGMA integrity_check").get()).toEqual({ integrity_check: "ok" });
    console.log(
      `${kills} kills, ${runs.length} runs, ${settled} outcomes recorded, ${takeovers} takeovers, ` +
        `${ran.length} step executions for ${new Set(ran.map((e) => `${e.run}/${e.seq}`)).size} steps`,
    );
    audit.close();
    store.close();
  });

  it("shuts out a frozen worker that wakes up after its run was taken over", { timeout: 30_000 }, async () => {
    const { file, store, audit, executions, client } = open();
    const { id } = client.start(chaos, items);
    const frozen = launch(file, 0);
    await until(() => executions().length > 0);
    frozen.kill("SIGSTOP");
    client.sendEvent(id, "go", { run: 1 });

    const other = launch(file, 0);
    await until(() => client.get(id).worker === `w${other.pid}`);
    frozen.kill("SIGCONT");
    await until(() => isFinished(client.get(id).status));
    await sleep(100);

    expect(client.get(id).status).toBe("completed");
    const commits = audit.prepare("SELECT seq, result, again FROM commits WHERE run_id = ? ORDER BY seq").all(id);
    expect(commits).toEqual(store.getCalls(id).map(({ seq, result }) => ({ seq, result, again: 0 })));
    expect(executions().filter((execution) => execution.repeated)).toEqual([]);
    audit.close();
    store.close();
  });
});
