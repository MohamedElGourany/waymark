import { randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { type Clock, type Duration, systemClock, toMs } from "./clock.js";
import { Execution } from "./execution.js";
import type { Store } from "./store.js";
import type { AnyWorkflow } from "./workflow.js";

export interface WorkerOptions {
  /** Workflows this worker can run. Runs of others are left for other workers. */
  workflows: readonly AnyWorkflow[];
  /** Runs worked on at the same time. A run that waits does not count. Default 10. */
  concurrency?: number;
  /**
   * How long after its last sign of life a worker counts as dead, and its runs
   * go to others. Must be longer than the event loop is ever blocked. Default "30s".
   */
  lease?: Duration;
  /** How often to look for runs, events and cancellations. Default "250ms". */
  poll?: Duration;
  /** Shown in the timeline. Default: host name, process id and a random part. */
  name?: string;
  clock?: Clock;
  random?: () => number;
  /** Called when the store fails, for example on a full disk. Default: console.error. */
  onError?: (error: unknown) => void;
}

/** Claims runs and works on them. Any number of workers, in any number of processes, can share a store. */
export class Worker {
  readonly name: string;
  private readonly workflows: ReadonlyMap<string, AnyWorkflow>;
  private readonly concurrency: number;
  private readonly leaseMs: number;
  private readonly pollMs: number;
  private readonly clock: Clock;
  private readonly random: () => number;
  private readonly onError: (error: unknown) => void;
  private readonly active = new Map<Execution, Promise<void>>();
  private looping: Promise<void> | undefined;
  private stopping = false;
  private wake: (() => void) | undefined;

  constructor(
    private readonly store: Store,
    options: WorkerOptions,
  ) {
    this.workflows = new Map(options.workflows.map((workflow) => [workflow.name, workflow]));
    if (this.workflows.size < options.workflows.length) throw new Error("Two workflows have the same name");
    this.concurrency = options.concurrency ?? 10;
    if (!(this.concurrency >= 1)) throw new RangeError("concurrency must be at least 1");
    this.leaseMs = toMs(options.lease ?? "30s");
    this.pollMs = toMs(options.poll ?? "250ms");
    if (this.leaseMs < 1 || this.pollMs < 1) throw new RangeError("lease and poll must be longer than zero");
    this.name = options.name ?? `${hostname()}:${process.pid}:${randomUUID().slice(0, 4)}`;
    this.clock = options.clock ?? systemClock;
    this.random = options.random ?? Math.random;
    this.onError = options.onError ?? ((error) => console.error("waymark:", error));
  }

  /** Works in the background until `stop` is called. */
  start(): void {
    if (this.stopping) throw new Error("This worker was stopped. Create a new one");
    this.looping ??= this.loop();
  }

  /**
   * Takes no new runs, lets the attempts under way end, and gives the runs back,
   * so that another worker can go on at once. Attempts that take longer than
   * `grace` are aborted, and run again later.
   */
  async stop({ grace = "10s" }: { grace?: Duration } = {}): Promise<void> {
    const graceMs = toMs(grace);
    this.stopping = true;
    this.wake?.();
    for (const execution of this.active.keys()) execution.stop("finish attempts");
    const cancel = this.clock.timer(graceMs, () => {
      for (const execution of this.active.keys()) execution.stop("now");
    });
    await Promise.all([this.looping, ...this.active.values()]);
    cancel();
  }

  /** Works until no run is ready, then returns. Runs that wait stay waiting. For tests and scheduled jobs. */
  async drain(): Promise<void> {
    if (this.looping) throw new Error("This worker is already running in the background");
    for (;;) {
      this.fill();
      if (this.active.size === 0) return;
      await Promise.race(this.active.values());
    }
  }

  private async loop(): Promise<void> {
    while (!this.stopping) {
      try {
        this.fill();
      } catch (error) {
        this.onError(error);
      }
      await new Promise<void>((resolve) => {
        const cancel = this.clock.timer(this.pollMs, resolve);
        this.wake = () => {
          cancel();
          resolve();
        };
      });
    }
  }

  private fill(): void {
    while (!this.stopping && this.active.size < this.concurrency) {
      const claim = this.store.claim({
        workflows: [...this.workflows.keys()],
        worker: this.name,
        at: this.clock.now(),
        leaseMs: this.leaseMs,
      });
      const workflow = claim && this.workflows.get(claim.run.workflow);
      if (!workflow) return;
      const { store, clock, random, leaseMs, pollMs } = this;
      const execution = new Execution(workflow, claim, { store, clock, random, leaseMs, pollMs });
      const ended = execution
        .execute()
        .catch((error: unknown) => this.onError(error))
        .finally(() => {
          this.active.delete(execution);
          this.wake?.();
        });
      this.active.set(execution, ended);
    }
  }
}
