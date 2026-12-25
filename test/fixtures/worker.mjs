// A worker process that dies at random, also between two statements of one transaction.
// Usage: node worker.mjs <database> <executions file> <chance to die per statement>
import { randomUUID } from "node:crypto";
import { appendFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import { DatabaseSync, StatementSync } from "node:sqlite";
import { SqliteStore, Worker, workflow } from "../../dist/index.js";

const [file, executions, chance] = process.argv.slice(2);
const name = `w${process.pid}`;

const reader = new DatabaseSync(file, { readOnly: true });
const lookup = reader.prepare(
  "SELECT calls.status, runs.worker FROM calls JOIN runs ON runs.id = run_id WHERE run_id = ? AND seq = ?",
);

/** Does some work with an outside effect, and notes it down as the outside world would see it. */
const work = (item) => async ({ idempotencyKey, number }) => {
  const nonce = `${item}/${randomUUID()}`;
  const [run, seq] = idempotencyKey.split("/");
  const row = lookup.get(run, Number(seq));
  // Only meaningful while this process still holds the run.
  const repeated = row.worker === name && row.status !== "running";
  appendFileSync(executions, `${JSON.stringify({ run, seq: Number(seq), nonce, repeated })}\n`);
  await sleep(Math.random() * 25);
  if (number % 5 === 1 && Math.random() < 0.15) throw new Error("busy");
  return nonce;
};

const options = { attempts: 1000, maxInterruptions: 1000, backoff: { first: 5, max: 20 } };

export const chaos = workflow("chaos", async (ctx, items) => {
  const plan = await ctx.step("plan", work("plan"), options);
  const branches = await Promise.all(
    items.map(async (item) => {
      const read = await ctx.step("read", work(item), options);
      if (item === "b") await ctx.sleep(30);
      const note = await ctx.step("note", work(item), options);
      return [read, note];
    }),
  );
  const [go, last] = await Promise.all([ctx.waitForEvent("go"), ctx.step("draft", work("draft"), options)]);
  const end = await ctx.step("publish", work("publish"), options);
  return { plan, branches, go, last, end };
});

function mayDie(prototype, method) {
  const original = prototype[method];
  prototype[method] = function (...args) {
    if (Math.random() < Number(chance)) process.kill(process.pid, "SIGKILL");
    return original.apply(this, args);
  };
}
for (const method of ["get", "all", "run"]) mayDie(StatementSync.prototype, method);
mayDie(DatabaseSync.prototype, "exec");

const worker = new Worker(new SqliteStore(file), {
  workflows: [chaos],
  name,
  concurrency: 4,
  lease: "1s",
  poll: "20ms",
});
worker.start();
process.on("SIGTERM", async () => {
  await worker.stop();
  process.exit(0);
});
