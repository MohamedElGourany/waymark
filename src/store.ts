import type { StoredError } from "./errors.js";
import type { Encoded } from "./json.js";

export type RunStatus = "queued" | "running" | "waiting" | "completed" | "failed" | "cancelled";

export interface RunRecord {
  id: string;
  workflow: string;
  key: string | null;
  status: RunStatus;
  input: Encoded;
  output: Encoded;
  error: StoredError | null;
  createdAt: number;
  finishedAt: number | null;
  /**
   * When a worker may claim the run: right away if it is queued, at the next
   * timer if it is waiting, and when the lease ends if it is running. Null if
   * only an event can wake it, or if it is finished.
   */
  readyAt: number | null;
  worker: string | null;
  /** Goes up by one with every claim. Writes that carry an older number are refused. */
  token: number;
}

export type CallKind = "step" | "sleep" | "event";

/**
 * - `open`: called, no outcome yet
 * - `running`: an attempt is under way
 * - `done`, `failed`: the outcome is recorded and never changes again
 * - `abandoned`: the run ended without needing it
 */
export type CallStatus = "open" | "running" | "done" | "failed" | "abandoned";

/** One `ctx.step`, `ctx.sleep` or `ctx.waitForEvent`, numbered in the order the workflow made them. */
export interface CallRecord {
  seq: number;
  kind: CallKind;
  name: string;
  status: CallStatus;
  /** How many recorded outcomes the workflow had been given when it made this call. */
  after: number;
  /** Order in which outcomes were recorded, which is the order a replay hands them out in. */
  position: number | null;
  result: Encoded;
  error: StoredError | null;
  /** End of a sleep, deadline of an event, or time of the next attempt. */
  wakeAt: number | null;
  /** Attempts begun, including those cut short by a crash or a restart. */
  starts: number;
  failures: number;
  /** Attempts cut short, because the worker disappeared or was stopped. */
  interruptions: number;
}

export type LogType =
  | "created"
  | "claimed"
  | "released"
  | "parked"
  | "called"
  | "started"
  | "retry"
  | "done"
  | "failed"
  | "event"
  | "run_completed"
  | "run_failed"
  | "run_cancelled"
  | "run_resumed";

export interface LogEntry {
  at: number;
  type: LogType;
  seq: number | null;
  detail: Record<string, unknown>;
}

export interface NewRun {
  id: string;
  workflow: string;
  key: string | null;
  input: Encoded;
}

export type NewCall = Pick<CallRecord, "seq" | "kind" | "name" | "after" | "wakeAt">;

/** Proof that a worker holds a run. It stops being valid when someone else claims the run. */
export interface Lease {
  runId: string;
  token: number;
}

export interface Claim {
  run: RunRecord;
  calls: CallRecord[];
}

export type Outcome = { ok: true; value: Encoded } | { ok: false; error: StoredError };

export interface ListOptions {
  workflow?: string;
  status?: RunStatus;
  limit?: number;
}

/**
 * Where runs are kept. Every method is one atomic change: it happens as a whole
 * or not at all, also when the process is killed halfway through.
 *
 * Methods that take a `Lease` throw `LeaseLostError`, and change nothing, if the
 * run is no longer running under that lease.
 *
 * The interface is synchronous on purpose. SQLite is, and it means that between
 * recording an outcome and acting on it nothing else can run in this process.
 */
export interface Store {
  /** Adds a run, or returns the one that already has this workflow and key. */
  createRun(run: NewRun, at: number): { run: RunRecord; created: boolean };
  getRun(runId: string): RunRecord | undefined;
  /** Newest first. */
  listRuns(options?: ListOptions): RunRecord[];
  getCalls(runId: string): CallRecord[];
  getLog(runId: string): LogEntry[];

  /** Hands the run that has been ready longest to a worker, under a new token. */
  claim(options: { workflows: string[]; worker: string; at: number; leaseMs: number }): Claim | undefined;
  /** Throws if the lease is lost. Changes nothing. */
  verify(lease: Lease): void;
  renew(lease: Lease, until: number): void;
  /** Gives the run back so that any worker can continue it at once. */
  release(lease: Lease, at: number): void;
  /** Gives the run back until its next timer, or until an event arrives. */
  park(lease: Lease, wakeAt: number | null, at: number): void;

  addCall(lease: Lease, call: NewCall, at: number): void;
  /** Counts a new attempt, before it begins, and returns its number. */
  startAttempt(lease: Lease, seq: number, at: number): number;
  retryLater(lease: Lease, seq: number, error: StoredError, wakeAt: number, at: number): void;
  /** Records the one outcome of a call and returns its position. Throws if it already has one. */
  settle(lease: Lease, seq: number, outcome: Outcome, at: number): number;
  /** Settles an open event call with the oldest unused event of its name sent before its deadline, if there is one. */
  takeEvent(lease: Lease, seq: number, at: number): { value: Encoded; position: number } | undefined;
  finish(lease: Lease, outcome: Outcome, at: number): void;

  /** Returns false if the run is already finished. */
  sendEvent(runId: string, name: string, payload: Encoded, at: number): boolean;
  /** Returns false if the run is already finished. */
  cancel(runId: string, at: number): boolean;
  /** Queues a failed run again. Throws if that cannot help. */
  resume(runId: string, at: number): void;

  close(): void;
}

export const isFinished = (status: RunStatus): boolean =>
  status === "completed" || status === "failed" || status === "cancelled";

/**
 * Decides which failed steps get another chance when a failed run is resumed.
 * A step may only be reopened if the workflow made no call after it was given
 * the failure, since such a call may have been a reaction to it.
 */
export function callsToReopen(run: RunRecord, calls: CallRecord[]): number[] {
  if (run.status !== "failed") throw new Error(`Run ${run.id} is ${run.status}, and only failed runs can be resumed`);
  const lastSeen = Math.max(0, ...calls.map((call) => call.after));
  const reopen = calls
    .filter((call) => call.kind === "step" && call.status === "failed" && (call.position ?? 0) >= lastSeen)
    .map((call) => call.seq);
  const culprit = calls.find((call) => call.seq === run.error?.seq);
  if (culprit && !reopen.includes(culprit.seq)) {
    throw new Error(
      `Run ${run.id} cannot be resumed: the workflow went on after step "${culprit.name}" failed, ` +
        "so running that step again would contradict what is recorded. Start a new run instead",
    );
  }
  return reopen;
}
