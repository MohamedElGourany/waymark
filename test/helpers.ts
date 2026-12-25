import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Client } from "../src/client.js";
import { ManualClock } from "../src/clock.js";
import { MemoryStore } from "../src/memory-store.js";
import { isFinished, type Store } from "../src/store.js";
import { Worker, type WorkerOptions } from "../src/worker.js";

export const newFile = (): string => join(mkdtempSync(join(tmpdir(), "waymark-")), "jobs.db");

/** A client and workers that share a store and a clock which only moves when told to. */
export function setup(store: Store = new MemoryStore()) {
  const clock = new ManualClock();
  const client = new Client(store, { clock });
  const worker = (options: WorkerOptions, on: Store = store): Worker =>
    new Worker(on, { clock, random: () => 0, ...options });
  return { store, clock, client, worker };
}

/** Lets a run go on until it ends, moving the clock past every wait. */
export async function finish(
  { client, clock }: Pick<ReturnType<typeof setup>, "client" | "clock">,
  runId: string,
  worker: Worker,
): Promise<void> {
  for (let i = 0; i < 100; i++) {
    await worker.drain();
    if (isFinished(client.get(runId).status)) return;
    clock.advance("1h");
  }
  throw new Error("The run does not end");
}

/** Waits in real time until something is true. */
export async function until(condition: () => boolean, ms = 5000): Promise<void> {
  const deadline = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`It did not happen in ${ms} ms`);
    await new Promise((resolve) => setTimeout(resolve, 2));
  }
}

/** Resolves after some turns of the event loop, so that parallel steps end in a chosen order. */
export async function turns(count: number): Promise<void> {
  for (let i = 0; i < count; i++) await new Promise((resolve) => setImmediate(resolve));
}
