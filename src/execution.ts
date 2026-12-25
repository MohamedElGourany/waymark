import { type Clock, toMs } from "./clock.js";
import {
  describeError,
  EventTimeoutError,
  LeaseLostError,
  NonDeterminismError,
  PermanentError,
  StepError,
  StepTimeoutError,
  type StoredError,
} from "./errors.js";
import { decode, encode, type Json } from "./json.js";
import { policy, type StepPolicy } from "./retry.js";
import type { CallKind, CallRecord, Claim, Lease, Outcome, RunRecord, Store } from "./store.js";
import { type AnyWorkflow, type Attempt, checkName, type Context } from "./workflow.js";

interface StepWork {
  run: (attempt: Attempt) => unknown;
  policy: StepPolicy;
}

/** A call the workflow has made in this execution. */
interface Call {
  record: CallRecord;
  work: StepWork | undefined;
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
}

export interface ExecutionOptions {
  store: Store;
  clock: Clock;
  random: () => number;
  leaseMs: number;
  pollMs: number;
}

/** Lets every promise callback that can run now run. */
const quiet = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

/**
 * Runs a workflow under one lease: from the claim until the run ends, has to
 * wait, or is lost.
 *
 * The workflow function starts from the top each time. Outcomes are handed to it
 * strictly one at a time, in the order they were recorded, and the next one only
 * when the code has gone as far as it can. This makes the order of its calls the
 * same in every replay, also with parallel branches, so that the n-th call can be
 * matched with the n-th recorded call.
 */
export class Execution {
  private readonly run: RunRecord;
  private readonly lease: Lease;
  private readonly recorded: CallRecord[];
  private readonly calls: Call[] = [];
  private readonly open = new Set<Call>();
  /** Outcomes the workflow has not been given yet. */
  private readonly inbox: CallRecord[];
  private readonly attempts = new Map<Call, AbortController>();
  /** One more than the position of the last outcome handed out. */
  private seen = 0;
  /** Whether the workflow is running because this class started it or gave it an outcome. */
  private inTurn = false;
  private result: Outcome | undefined;
  private fault: { error: unknown } | undefined;
  private over = false;
  private stopping: "no" | "finish attempts" | "now" = "no";
  private renewedAt: number;
  private checkedAt: number;
  private changed = false;
  private wake: (() => void) | undefined;

  constructor(
    private readonly workflow: AnyWorkflow,
    claim: Claim,
    private readonly options: ExecutionOptions,
  ) {
    this.run = claim.run;
    this.lease = { runId: claim.run.id, token: claim.run.token };
    this.recorded = claim.calls;
    this.inbox = claim.calls
      .filter((call) => call.position !== null)
      .sort((a, b) => (a.position ?? 0) - (b.position ?? 0));
    this.renewedAt = this.checkedAt = options.clock.now();
  }

  /** Rejects only if the store fails. The run then stays leased, and is claimed again when the lease ends. */
  async execute(): Promise<void> {
    let reason = new Error("The run no longer needs this step");
    try {
      await this.loop().catch((error: unknown) => {
        if (!(error instanceof NonDeterminismError)) throw error;
        this.options.store.finish(this.lease, { ok: false, error: describeError(error) }, this.options.clock.now());
      });
    } catch (error) {
      if (!(error instanceof LeaseLostError)) throw error;
      reason = error;
    } finally {
      this.over = true;
      for (const controller of this.attempts.values()) controller.abort(reason);
    }
  }

  /** Gives the run back once its attempts have ended, or at once. */
  stop(when: "finish attempts" | "now"): void {
    this.stopping = when;
    this.notify();
  }

  private async loop(): Promise<void> {
    const { store, clock } = this.options;
    this.start();
    for (;;) {
      await quiet();
      this.inTurn = false;
      this.changed = false;
      if (this.fault) throw this.fault.error;
      if (this.result) return this.finish(this.result);
      this.keepLease();
      if (this.stopping === "now" || (this.stopping !== "no" && this.attempts.size === 0)) {
        return store.release(this.lease, clock.now());
      }
      if (this.deliver() || this.advance()) continue;
      if (this.attempts.size === 0 && this.open.size > 0) {
        return store.park(this.lease, this.nextWake(), clock.now());
      }
      await this.nextChange();
    }
  }

  private start(): void {
    this.inTurn = true;
    const { name, run } = this.workflow;
    const input = decode(this.run.input) as never;
    void (async () => run(this.context(), input))()
      .then((output): Outcome => ({ ok: true, value: encode(output, `The output of workflow "${name}"`) }))
      .catch((error: unknown): Outcome => ({ ok: false, error: describeError(error) }))
      .then((result) => {
        this.result = result;
        this.notify();
      });
  }

  private context(): Context {
    const now = (): number => this.options.clock.now();
    return {
      runId: this.run.id,
      step: <T>(name: string, run: (attempt: Attempt) => T | Promise<T>, options = {}) => {
        checkName(name, "step");
        return this.call("step", name, null, { run, policy: policy(options) }) as Promise<T>;
      },
      sleep: (duration) => this.call("sleep", "sleep", now() + toMs(duration)) as Promise<void>,
      waitForEvent: (name, { timeout } = {}) => {
        checkName(name, "event");
        return this.call("event", name, timeout === undefined ? null : now() + toMs(timeout)) as Promise<Json>;
      },
    };
  }

  /** The workflow made a call: match it with the recorded one, or record it. */
  private call(kind: CallKind, name: string, wakeAt: number | null, work?: StepWork): Promise<unknown> {
    const { promise, resolve, reject } = Promise.withResolvers<unknown>();
    // The workflow may start several steps and await them later. Until then a failure must not count as unhandled.
    promise.catch(() => {});
    if (this.over || this.fault) return promise;
    try {
      if (!this.inTurn) throw new NonDeterminismError(outOfTurn(label({ kind, name })));
      const seq = this.calls.length;
      let record = this.recorded[seq];
      if (record && (record.kind !== kind || record.name !== name)) {
        throw this.mismatch(record, `now it is ${label({ kind, name })}`);
      }
      if (!record) {
        const call = { seq, kind, name, after: this.seen, wakeAt };
        this.options.store.addCall(this.lease, call, this.options.clock.now());
        record = { ...call, status: "open", position: null, result: null, error: null, starts: 0, failures: 0, interruptions: 0 };
      }
      const call: Call = { record, work, resolve, reject };
      this.calls.push(call);
      if (record.position === null) this.open.add(call);
    } catch (error) {
      // Not thrown into the workflow, whose own error handling could swallow it.
      this.fail(error);
    }
    return promise;
  }

  /** Gives the workflow the next recorded outcome. Returns false if there is none. */
  private deliver(): boolean {
    const next = this.inbox.shift();
    if (!next) {
      const missing = this.recorded[this.calls.length];
      if (missing) throw this.mismatch(missing, "now the workflow does not get to it");
      return false;
    }
    const call = this.calls[next.seq];
    if (!call) throw this.mismatch(next, "now the workflow does not get to it in time");
    this.seen = (next.position ?? 0) + 1;
    this.inTurn = true;
    if (next.status === "done") call.resolve(decode(next.result));
    else call.reject(failure(next));
    return true;
  }

  /** Starts attempts and settles waits that are due. Returns true if there is something new to deliver. */
  private advance(): boolean {
    const { store, clock } = this.options;
    for (const call of this.open) {
      const { record } = call;
      const now = clock.now();
      const due = record.wakeAt !== null && record.wakeAt <= now;
      if (record.kind === "step") {
        const waiting = record.wakeAt !== null && !due;
        if (!waiting && !this.attempts.has(call) && this.stopping === "no") this.begin(call);
      } else if (record.kind === "sleep") {
        if (due) this.settle(call, { ok: true, value: null });
      } else {
        const event = store.takeEvent(this.lease, record.seq, now);
        if (event) this.settled(call, { ok: true, value: event.value }, event.position);
        else if (due) this.settle(call, { ok: false, error: describeError(new EventTimeoutError(record.name)) });
      }
    }
    return this.inbox.length > 0;
  }

  private begin(call: Call): void {
    const { store, clock } = this.options;
    const { record, work } = call;
    if (!work) return;
    if (record.interruptions >= work.policy.maxInterruptions) {
      const message = `it was cut short by a crash or a shutdown ${record.interruptions} times`;
      return this.settle(call, { ok: false, error: { name: "InterruptionLimitError", message } });
    }
    const number = store.startAttempt(this.lease, record.seq, clock.now());
    record.wakeAt = null;
    const controller = new AbortController();
    const { timeout } = work.policy;
    const cancelTimeout =
      timeout === undefined
        ? undefined
        : clock.timer(timeout, () => controller.abort(new StepTimeoutError(`no result after ${timeout} ms`)));
    this.attempts.set(call, controller);

    const { signal } = controller;
    const aborted = new Promise<never>((_, reject) =>
      signal.addEventListener("abort", () => reject(signal.reason as Error), { once: true }),
    );
    const attempt = { signal, number, idempotencyKey: `${this.run.id}/${record.seq}` };
    // The race ends an attempt that ignores its signal. What it returns later is dropped.
    void Promise.race([(async () => work.run(attempt))(), aborted])
      .then((value): Outcome => ({ ok: true, value: encode(value, `The result of step "${record.name}"`) }))
      .then(
        (outcome) => this.over || this.settle(call, outcome),
        (error: unknown) => this.over || this.attemptFailed(call, work.policy, error),
      )
      .catch((error: unknown) => this.fail(error))
      .finally(() => {
        cancelTimeout?.();
        this.attempts.delete(call);
        this.notify();
      });
  }

  private attemptFailed(call: Call, { attempts, delay }: StepPolicy, cause: unknown): void {
    const { store, clock, random } = this.options;
    const { record } = call;
    const error = describeError(cause);
    if (cause instanceof PermanentError || record.failures + 1 >= attempts) {
      return this.settle(call, { ok: false, error });
    }
    const now = clock.now();
    const wakeAt = now + delay(record.failures + 1, random());
    store.retryLater(this.lease, record.seq, error, wakeAt, now);
    record.failures++;
    record.wakeAt = wakeAt;
  }

  private settle(call: Call, outcome: Outcome): void {
    const { store, clock } = this.options;
    this.settled(call, outcome, store.settle(this.lease, call.record.seq, outcome, clock.now()));
  }

  private settled(call: Call, outcome: Outcome, position: number): void {
    const { record } = call;
    record.position = position;
    if (outcome.ok) {
      record.status = "done";
      record.result = outcome.value;
    } else {
      record.status = "failed";
      record.error = outcome.error;
    }
    this.open.delete(call);
    this.inbox.push(record);
  }

  private finish(outcome: Outcome): void {
    const missing = this.recorded[this.calls.length];
    if (missing) {
      const end = outcome.ok ? "ends before it" : `fails before it with ${outcome.error.name}: ${outcome.error.message}`;
      throw this.mismatch(missing, `now the workflow ${end}`);
    }
    this.options.store.finish(this.lease, outcome, this.options.clock.now());
  }

  private mismatch(record: CallRecord, now: string): NonDeterminismError {
    return new NonDeterminismError(
      `Workflow "${this.workflow.name}" does not match what this run recorded. ` +
        `Call ${record.seq + 1} was ${label(record)}, and ${now}. The recorded results are kept. ` +
        "Put the old code back and resume the run, or give the changed workflow a new name and start a new run",
    );
  }

  private keepLease(): void {
    const { store, clock, leaseMs, pollMs } = this.options;
    const now = clock.now();
    if (now >= this.renewedAt + leaseMs / 3) {
      store.renew(this.lease, now + leaseMs);
      this.renewedAt = this.checkedAt = now;
    } else if (now >= this.checkedAt + pollMs) {
      // Notices a cancelled run sooner than the next renewal would.
      store.verify(this.lease);
      this.checkedAt = now;
    }
  }

  private nextWake(): number | null {
    let next: number | null = null;
    for (const { record } of this.open) {
      if (record.wakeAt !== null) next = Math.min(next ?? record.wakeAt, record.wakeAt);
    }
    return next;
  }

  /** Waits until an attempt ends, a timer is due, or it is time to look at the store again. */
  private async nextChange(): Promise<void> {
    if (this.changed) return;
    const { clock, leaseMs, pollMs } = this.options;
    const now = clock.now();
    const wait = Math.min(pollMs, leaseMs / 3, (this.nextWake() ?? Number.POSITIVE_INFINITY) - now);
    await new Promise<void>((resolve) => {
      const cancel = clock.timer(Math.max(0, wait), resolve);
      this.wake = () => {
        cancel();
        resolve();
      };
    });
  }

  private notify(): void {
    this.changed = true;
    this.wake?.();
  }

  private fail(error: unknown): void {
    this.fault ??= { error };
    this.notify();
  }
}

function label({ kind, name }: Pick<CallRecord, "kind" | "name">): string {
  if (kind === "sleep") return "a sleep";
  return kind === "event" ? `a wait for event "${name}"` : `step "${name}"`;
}

const outOfTurn = (call: string): string =>
  `The workflow got to ${call} after waiting for something other than ctx, which a replay cannot repeat. ` +
  "Put requests, timers, file access and other waiting inside a step. A step cannot contain another step";

function failure(record: CallRecord): Error {
  if (record.kind === "event") return new EventTimeoutError(record.name);
  const cause: StoredError = record.error ?? { name: "Error", message: "unknown" };
  return new StepError(record.name, record.seq, record.failures + 1, cause);
}
