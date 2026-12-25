import { LeaseLostError, RunNotFoundError, type StoredError } from "./errors.js";
import type { Encoded } from "./json.js";
import {
  type CallRecord,
  callsToReopen,
  type Claim,
  isFinished,
  type Lease,
  type ListOptions,
  type LogEntry,
  type LogType,
  type NewCall,
  type NewRun,
  type Outcome,
  type RunRecord,
  type RunStatus,
  type Store,
} from "./store.js";

interface StoredEvent {
  name: string;
  payload: Encoded;
  sentAt: number;
  taken: boolean;
}

interface Entry {
  run: RunRecord;
  calls: CallRecord[];
  events: StoredEvent[];
  log: LogEntry[];
}

/** Keeps runs in this process only. For tests, and for work that need not survive a restart. */
export class MemoryStore implements Store {
  private readonly entries = new Map<string, Entry>();

  createRun(run: NewRun, at: number): { run: RunRecord; created: boolean } {
    for (const { run: existing } of this.entries.values()) {
      if (run.key !== null && existing.key === run.key && existing.workflow === run.workflow) {
        return { run: structuredClone(existing), created: false };
      }
    }
    const record: RunRecord = {
      ...run,
      status: "queued",
      output: null,
      error: null,
      createdAt: at,
      finishedAt: null,
      readyAt: at,
      worker: null,
      token: 0,
    };
    const entry: Entry = { run: record, calls: [], events: [], log: [] };
    this.entries.set(run.id, entry);
    log(entry, at, "created");
    return { run: structuredClone(record), created: true };
  }

  getRun(runId: string): RunRecord | undefined {
    return structuredClone(this.entries.get(runId)?.run);
  }

  listRuns({ workflow, status, limit = 100 }: ListOptions = {}): RunRecord[] {
    return [...this.entries.values()]
      .map(({ run }) => run)
      .filter((run) => (workflow ?? run.workflow) === run.workflow && (status ?? run.status) === run.status)
      .reverse()
      .sort((a, b) => b.createdAt - a.createdAt)
      .slice(0, limit)
      .map((run) => structuredClone(run));
  }

  getCalls(runId: string): CallRecord[] {
    return structuredClone(this.entries.get(runId)?.calls ?? []);
  }

  getLog(runId: string): LogEntry[] {
    return structuredClone(this.entries.get(runId)?.log ?? []);
  }

  claim(options: { workflows: string[]; worker: string; at: number; leaseMs: number }): Claim | undefined {
    const { workflows, worker, at, leaseMs } = options;
    let next: Entry | undefined;
    for (const entry of this.entries.values()) {
      const { readyAt, workflow } = entry.run;
      if (readyAt === null || readyAt > at || !workflows.includes(workflow)) continue;
      if (!next || readyAt < (next.run.readyAt ?? 0)) next = entry;
    }
    if (!next) return undefined;
    const { run, calls } = next;
    const lostBy = run.status === "running" ? run.worker : null;
    interrupt(calls);
    Object.assign(run, { status: "running", worker, token: run.token + 1, readyAt: at + leaseMs });
    log(next, at, "claimed", null, lostBy === null ? { worker } : { worker, lostBy });
    return structuredClone({ run, calls });
  }

  verify(lease: Lease): void {
    this.held(lease);
  }

  renew(lease: Lease, until: number): void {
    this.held(lease).run.readyAt = until;
  }

  release(lease: Lease, at: number): void {
    const entry = this.held(lease);
    interrupt(entry.calls);
    Object.assign(entry.run, { status: "queued", readyAt: at, worker: null });
    log(entry, at, "released");
  }

  park(lease: Lease, wakeAt: number | null, at: number): void {
    const entry = this.held(lease);
    const arrived = entry.calls.some((call) => call.kind === "event" && call.status === "open" && find(entry, call));
    Object.assign(entry.run, { status: "waiting", readyAt: arrived ? at : wakeAt, worker: null });
    log(entry, at, "parked");
  }

  addCall(lease: Lease, call: NewCall, at: number): void {
    const entry = this.held(lease);
    if (call.seq !== entry.calls.length) throw new Error(`Call ${call.seq} is out of order`);
    entry.calls.push({
      ...call,
      status: "open",
      position: null,
      result: null,
      error: null,
      starts: 0,
      failures: 0,
      interruptions: 0,
    });
    if (call.kind !== "step") log(entry, at, "called", call.seq, { until: call.wakeAt });
  }

  startAttempt(lease: Lease, seq: number, at: number): number {
    const entry = this.held(lease);
    const call = openCall(entry, seq);
    call.status = "running";
    call.wakeAt = null;
    call.starts++;
    log(entry, at, "started", seq, { attempt: call.starts });
    return call.starts;
  }

  retryLater(lease: Lease, seq: number, error: StoredError, wakeAt: number, at: number): void {
    const entry = this.held(lease);
    const call = openCall(entry, seq);
    call.status = "open";
    call.wakeAt = wakeAt;
    call.failures++;
    log(entry, at, "retry", seq, { error, until: wakeAt });
  }

  settle(lease: Lease, seq: number, outcome: Outcome, at: number): number {
    return settle(this.held(lease), seq, outcome, at);
  }

  takeEvent(lease: Lease, seq: number, at: number): { value: Encoded; position: number } | undefined {
    const entry = this.held(lease);
    const event = find(entry, openCall(entry, seq));
    if (!event) return undefined;
    event.taken = true;
    return { value: event.payload, position: settle(entry, seq, { ok: true, value: event.payload }, at) };
  }

  finish(lease: Lease, outcome: Outcome, at: number): void {
    const entry = this.held(lease);
    if (outcome.ok) {
      end(entry, "completed", at);
      entry.run.output = outcome.value;
      log(entry, at, "run_completed");
    } else {
      end(entry, "failed", at);
      entry.run.error = structuredClone(outcome.error);
      log(entry, at, "run_failed", null, { error: outcome.error });
    }
  }

  sendEvent(runId: string, name: string, payload: Encoded, at: number): boolean {
    const entry = this.existing(runId);
    if (isFinished(entry.run.status)) return false;
    entry.events.push({ name, payload, sentAt: at, taken: false });
    if (entry.run.status === "waiting") entry.run.readyAt = Math.min(entry.run.readyAt ?? at, at);
    log(entry, at, "event", null, { name });
    return true;
  }

  cancel(runId: string, at: number): boolean {
    const entry = this.existing(runId);
    if (isFinished(entry.run.status)) return false;
    end(entry, "cancelled", at);
    log(entry, at, "run_cancelled");
    return true;
  }

  resume(runId: string, at: number): void {
    const entry = this.existing(runId);
    const reopen = callsToReopen(entry.run, entry.calls);
    for (const call of entry.calls) {
      if (call.status === "abandoned") call.status = "open";
      if (reopen.includes(call.seq)) {
        Object.assign(call, { status: "open", position: null, error: null, wakeAt: null, failures: 0, interruptions: 0 });
      }
    }
    Object.assign(entry.run, { status: "queued", error: null, finishedAt: null, readyAt: at });
    log(entry, at, "run_resumed");
  }

  close(): void {}

  private existing(runId: string): Entry {
    const entry = this.entries.get(runId);
    if (!entry) throw new RunNotFoundError(runId);
    return entry;
  }

  private held(lease: Lease): Entry {
    const entry = this.entries.get(lease.runId);
    if (entry?.run.status !== "running" || entry.run.token !== lease.token) throw new LeaseLostError(lease.runId);
    return entry;
  }
}

function log(entry: Entry, at: number, type: LogType, seq: number | null = null, detail: LogEntry["detail"] = {}): void {
  entry.log.push(structuredClone({ at, type, seq, detail }));
}

function interrupt(calls: CallRecord[]): void {
  for (const call of calls) {
    if (call.status !== "running") continue;
    call.status = "open";
    call.interruptions++;
  }
}

function openCall(entry: Entry, seq: number): CallRecord {
  const call = entry.calls[seq];
  if (call?.status !== "open" && call?.status !== "running") throw new Error(`Call ${seq} is not open`);
  return call;
}

function settle(entry: Entry, seq: number, outcome: Outcome, at: number): number {
  const call = openCall(entry, seq);
  const position = Math.max(-1, ...entry.calls.map((other) => other.position ?? -1)) + 1;
  call.position = position;
  call.wakeAt = null;
  if (outcome.ok) {
    call.status = "done";
    call.result = outcome.value;
    log(entry, at, "done", seq);
  } else {
    call.status = "failed";
    call.error = structuredClone(outcome.error);
    log(entry, at, "failed", seq, { error: outcome.error });
  }
  return position;
}

function find(entry: Entry, call: CallRecord): StoredEvent | undefined {
  const deadline = call.wakeAt ?? Number.POSITIVE_INFINITY;
  return entry.events.find((event) => !event.taken && event.name === call.name && event.sentAt < deadline);
}

function end(entry: Entry, status: RunStatus, at: number): void {
  for (const call of entry.calls) {
    if (call.status === "open" || call.status === "running") call.status = "abandoned";
  }
  Object.assign(entry.run, { status, finishedAt: at, readyAt: null, worker: null });
}
