import { randomUUID } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { type Clock, type Duration, systemClock, toMs } from "./clock.js";
import { KeyConflictError, RunCancelledError, RunFailedError, RunNotFoundError } from "./errors.js";
import { decode, encode } from "./json.js";
import type { ListOptions, RunRecord, Store } from "./store.js";
import { timeline } from "./timeline.js";
import { checkName, type Workflow } from "./workflow.js";

export interface StartOptions {
  /**
   * Starting the same workflow again with the same key returns the first run
   * instead of a second one. Use something that names the job, such as an order
   * number.
   */
  key?: string;
}

/** Starts runs and talks to them. Works in a different process than the workers too. */
export class Client {
  private readonly clock: Clock;

  constructor(
    private readonly store: Store,
    options: { clock?: Clock } = {},
  ) {
    this.clock = options.clock ?? systemClock;
  }

  /** Queues a run. When this returns, the run is stored and will not be lost. */
  start<Input, Output>(
    workflow: Workflow<Input, Output>,
    input: Input,
    { key }: StartOptions = {},
  ): { id: string; created: boolean } {
    if (key !== undefined) checkName(key, "key");
    const encoded = encode(input, `The input of workflow "${workflow.name}"`);
    const { run, created } = this.store.createRun(
      { id: randomUUID(), workflow: workflow.name, key: key ?? null, input: encoded },
      this.clock.now(),
    );
    if (!created && !isDeepStrictEqual(decode(run.input), decode(encoded))) {
      throw new KeyConflictError(`Run ${run.id} of "${workflow.name}" already has key "${key}", with a different input`);
    }
    return { id: run.id, created };
  }

  /**
   * Waits for a run to end and returns its output. Throws `RunFailedError` or
   * `RunCancelledError` if it ended another way.
   */
  async result<Input, Output>(
    workflow: Workflow<Input, Output>,
    runId: string,
    { poll = "100ms", signal }: { poll?: Duration; signal?: AbortSignal } = {},
  ): Promise<Output> {
    const pollMs = toMs(poll);
    for (;;) {
      signal?.throwIfAborted();
      const run = this.get(runId);
      if (run.workflow !== workflow.name) {
        throw new Error(`Run ${runId} is of workflow "${run.workflow}", not "${workflow.name}"`);
      }
      if (run.status === "completed") return decode(run.output) as Output;
      if (run.status === "failed") throw new RunFailedError(runId, run.error ?? { name: "Error", message: "unknown" });
      if (run.status === "cancelled") throw new RunCancelledError(runId);
      await new Promise<void>((resolve) => {
        const stop = (): void => {
          cancel();
          resolve();
        };
        const cancel = this.clock.timer(pollMs, () => {
          signal?.removeEventListener("abort", stop);
          resolve();
        });
        signal?.addEventListener("abort", stop, { once: true });
      });
    }
  }

  /**
   * Hands an event to a run. It is kept until the run waits for it. Returns false
   * if the run is already finished, and nobody will see the event.
   */
  sendEvent(runId: string, name: string, payload: unknown = null): boolean {
    checkName(name, "event");
    return this.store.sendEvent(runId, name, encode(payload, `The payload of event "${name}"`), this.clock.now());
  }

  /**
   * Ends a run. No result is recorded for it after this. Steps under way get
   * their AbortSignal when the worker next looks. Returns false if the run is
   * already finished.
   */
  cancel(runId: string): boolean {
    return this.store.cancel(runId, this.clock.now());
  }

  /**
   * Continues a failed run where it stopped, for example after fixing a bug or
   * topping up an account. Finished steps keep their results, and the step that
   * failed gets a new set of attempts.
   */
  resume(runId: string): void {
    this.store.resume(runId, this.clock.now());
  }

  get(runId: string): RunRecord {
    const run = this.store.getRun(runId);
    if (!run) throw new RunNotFoundError(runId);
    return run;
  }

  /** The run as a readable timeline. */
  inspect(runId: string): string {
    return timeline(this.get(runId), this.store.getCalls(runId), this.store.getLog(runId));
  }

  list(options?: ListOptions): RunRecord[] {
    return this.store.listRuns(options);
  }
}
