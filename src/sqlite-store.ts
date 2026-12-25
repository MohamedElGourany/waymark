import { closeSync, openSync } from "node:fs";
import { DatabaseSync, type SQLInputValue, type StatementSync } from "node:sqlite";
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

const VERSION = 1;

const SCHEMA = `
  CREATE TABLE runs (
    id          TEXT PRIMARY KEY,
    workflow    TEXT NOT NULL,
    key         TEXT,
    status      TEXT NOT NULL CHECK (status IN ('queued', 'running', 'waiting', 'completed', 'failed', 'cancelled')),
    input       TEXT,
    output      TEXT,
    error       TEXT,
    created_at  INTEGER NOT NULL,
    finished_at INTEGER,
    ready_at    INTEGER,
    worker      TEXT,
    token       INTEGER NOT NULL DEFAULT 0,
    UNIQUE (workflow, key)
  ) STRICT;
  CREATE INDEX runs_ready ON runs (ready_at) WHERE ready_at IS NOT NULL;
  CREATE INDEX runs_created ON runs (created_at);

  CREATE TABLE calls (
    run_id        TEXT NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    seq           INTEGER NOT NULL,
    kind          TEXT NOT NULL CHECK (kind IN ('step', 'sleep', 'event')),
    name          TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('open', 'running', 'done', 'failed', 'abandoned')),
    after         INTEGER NOT NULL,
    position      INTEGER,
    result        TEXT,
    error         TEXT,
    wake_at       INTEGER,
    starts        INTEGER NOT NULL DEFAULT 0,
    failures      INTEGER NOT NULL DEFAULT 0,
    interruptions INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, seq),
    UNIQUE (run_id, position),
    CHECK ((position IS NOT NULL) = (status IN ('done', 'failed')))
  ) STRICT, WITHOUT ROWID;

  CREATE TABLE events (
    id      INTEGER PRIMARY KEY,
    run_id  TEXT NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    name    TEXT NOT NULL,
    payload TEXT,
    sent_at INTEGER NOT NULL,
    taken   INTEGER NOT NULL DEFAULT 0
  ) STRICT;
  CREATE INDEX events_unused ON events (run_id, name) WHERE taken = 0;

  CREATE TABLE log (
    id     INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs (id) ON DELETE CASCADE,
    at     INTEGER NOT NULL,
    type   TEXT NOT NULL,
    seq    INTEGER,
    detail TEXT NOT NULL
  ) STRICT;
  CREATE INDEX log_run ON log (run_id);
`;

const RUN = `id, workflow, key, status, input, output, error, created_at AS createdAt,
  finished_at AS finishedAt, ready_at AS readyAt, worker, token`;
const CALL = `seq, kind, name, status, after, position, result, error, wake_at AS wakeAt,
  starts, failures, interruptions`;

type Row<T extends { error: StoredError | null }> = Omit<T, "error"> & { error: string | null };

export interface SqliteStoreOptions {
  /** How long to wait for another process that is writing. Default 10 seconds. */
  busyTimeoutMs?: number;
}

/**
 * Keeps runs in one SQLite file that several processes on the same machine can
 * share. An outcome is on disk before the workflow sees it.
 */
export class SqliteStore implements Store {
  private readonly db: DatabaseSync;
  private readonly statements = new Map<string, StatementSync>();

  constructor(path: string, { busyTimeoutMs = 10_000 }: SqliteStoreOptions = {}) {
    // Inputs and results can be private, so a new file is readable by its owner only.
    if (path !== ":memory:") closeSync(openSync(path, "a", 0o600));
    this.db = new DatabaseSync(path);
    try {
      this.db.exec(`PRAGMA busy_timeout = ${Math.trunc(busyTimeoutMs)}`);
      this.isEmpty(); // Throws for a foreign file, before anything in it is changed.
      this.db.exec("PRAGMA journal_mode = WAL");
      this.db.exec("PRAGMA synchronous = FULL");
      this.db.exec("PRAGMA foreign_keys = ON");
      this.migrate();
    } catch (error) {
      this.db.close();
      throw error;
    }
  }

  createRun(run: NewRun, at: number): { run: RunRecord; created: boolean } {
    return this.write(() => {
      const { changes } = this.run(
        `INSERT INTO runs (id, workflow, key, status, input, created_at, ready_at)
         VALUES (?, ?, ?, 'queued', ?, ?, ?) ON CONFLICT (workflow, key) DO NOTHING`,
        run.id,
        run.workflow,
        run.key,
        run.input,
        at,
        at,
      );
      const created = changes === 1;
      if (created) this.log(run.id, at, "created");
      const row = created
        ? this.get(`SELECT ${RUN} FROM runs WHERE id = ?`, run.id)
        : this.get(`SELECT ${RUN} FROM runs WHERE workflow = ? AND key = ?`, run.workflow, run.key);
      return { run: toRun(row), created };
    });
  }

  getRun(runId: string): RunRecord | undefined {
    const row = this.get(`SELECT ${RUN} FROM runs WHERE id = ?`, runId);
    return row && toRun(row);
  }

  listRuns({ workflow, status, limit = 100 }: ListOptions = {}): RunRecord[] {
    return this.all(
      `SELECT ${RUN} FROM runs WHERE workflow = coalesce(?, workflow) AND status = coalesce(?, status)
       ORDER BY created_at DESC, rowid DESC LIMIT ?`,
      workflow ?? null,
      status ?? null,
      limit,
    ).map(toRun);
  }

  getCalls(runId: string): CallRecord[] {
    return this.all(`SELECT ${CALL} FROM calls WHERE run_id = ? ORDER BY seq`, runId).map(toCall);
  }

  getLog(runId: string): LogEntry[] {
    return this.all("SELECT at, type, seq, detail FROM log WHERE run_id = ? ORDER BY id", runId).map((row) => {
      const entry = row as unknown as Omit<LogEntry, "detail"> & { detail: string };
      return { ...entry, detail: JSON.parse(entry.detail) as LogEntry["detail"] };
    });
  }

  claim(options: { workflows: string[]; worker: string; at: number; leaseMs: number }): Claim | undefined {
    const { workflows, worker, at, leaseMs } = options;
    const next = () =>
      this.get(
        `SELECT ${RUN} FROM runs WHERE ready_at <= ? AND workflow IN (SELECT value FROM json_each(?))
         ORDER BY ready_at LIMIT 1`,
        at,
        JSON.stringify(workflows),
      );
    // Idle workers ask often. Look first, and take the write lock only if there is something to claim.
    if (!next()) return undefined;
    return this.write(() => {
      const row = next();
      if (!row) return undefined;
      const { id, status, worker: previous } = toRun(row);
      const lostBy = status === "running" ? previous : null;
      this.interrupt(id);
      this.run(
        "UPDATE runs SET status = 'running', worker = ?, token = token + 1, ready_at = ? WHERE id = ?",
        worker,
        at + leaseMs,
        id,
      );
      this.log(id, at, "claimed", null, lostBy === null ? { worker } : { worker, lostBy });
      return { run: toRun(this.get(`SELECT ${RUN} FROM runs WHERE id = ?`, id)), calls: this.getCalls(id) };
    });
  }

  verify({ runId, token }: Lease): void {
    if (!this.get("SELECT 1 FROM runs WHERE id = ? AND token = ? AND status = 'running'", runId, token)) {
      throw new LeaseLostError(runId);
    }
  }

  renew(lease: Lease, until: number): void {
    this.fenced(lease, () => this.run("UPDATE runs SET ready_at = ? WHERE id = ?", until, lease.runId));
  }

  release(lease: Lease, at: number): void {
    this.fenced(lease, () => {
      this.interrupt(lease.runId);
      this.run("UPDATE runs SET status = 'queued', ready_at = ?, worker = NULL WHERE id = ?", at, lease.runId);
      this.log(lease.runId, at, "released");
    });
  }

  park(lease: Lease, wakeAt: number | null, at: number): void {
    this.fenced(lease, () => {
      const arrived = this.get(
        `SELECT 1 FROM calls JOIN events USING (run_id, name)
         WHERE run_id = ? AND kind = 'event' AND status = 'open' AND taken = 0
           AND (wake_at IS NULL OR sent_at < wake_at)`,
        lease.runId,
      );
      this.run(
        "UPDATE runs SET status = 'waiting', ready_at = ?, worker = NULL WHERE id = ?",
        arrived ? at : wakeAt,
        lease.runId,
      );
      this.log(lease.runId, at, "parked");
    });
  }

  addCall(lease: Lease, call: NewCall, at: number): void {
    this.fenced(lease, () => {
      const row = this.get("SELECT coalesce(max(seq), -1) + 1 AS next FROM calls WHERE run_id = ?", lease.runId);
      if (call.seq !== row?.next) throw new Error(`Call ${call.seq} is out of order`);
      this.run(
        "INSERT INTO calls (run_id, seq, kind, name, status, after, wake_at) VALUES (?, ?, ?, ?, 'open', ?, ?)",
        lease.runId,
        call.seq,
        call.kind,
        call.name,
        call.after,
        call.wakeAt,
      );
      if (call.kind !== "step") this.log(lease.runId, at, "called", call.seq, { until: call.wakeAt });
    });
  }

  startAttempt(lease: Lease, seq: number, at: number): number {
    return this.fenced(lease, () => {
      const attempt = this.openCall(lease.runId, seq).starts + 1;
      this.run(
        "UPDATE calls SET status = 'running', wake_at = NULL, starts = ? WHERE run_id = ? AND seq = ?",
        attempt,
        lease.runId,
        seq,
      );
      this.log(lease.runId, at, "started", seq, { attempt });
      return attempt;
    });
  }

  retryLater(lease: Lease, seq: number, error: StoredError, wakeAt: number, at: number): void {
    this.fenced(lease, () => {
      this.openCall(lease.runId, seq);
      this.run(
        "UPDATE calls SET status = 'open', wake_at = ?, failures = failures + 1 WHERE run_id = ? AND seq = ?",
        wakeAt,
        lease.runId,
        seq,
      );
      this.log(lease.runId, at, "retry", seq, { error, until: wakeAt });
    });
  }

  settle(lease: Lease, seq: number, outcome: Outcome, at: number): number {
    return this.fenced(lease, () => this.recordOutcome(lease.runId, seq, outcome, at));
  }

  takeEvent(lease: Lease, seq: number, at: number): { value: Encoded; position: number } | undefined {
    this.verify(lease);
    const next = () => {
      const call = this.openCall(lease.runId, seq);
      return this.get(
        `SELECT id, payload FROM events
         WHERE run_id = ? AND name = ? AND taken = 0 AND sent_at < coalesce(?, sent_at + 1) ORDER BY id LIMIT 1`,
        lease.runId,
        call.name,
        call.wakeAt,
      ) as { id: number; payload: Encoded } | undefined;
    };
    // As in claim: most of the time there is nothing, and no need for the write lock.
    if (!next()) return undefined;
    return this.fenced(lease, () => {
      const event = next();
      if (!event) return undefined;
      this.run("UPDATE events SET taken = 1 WHERE id = ?", event.id);
      const position = this.recordOutcome(lease.runId, seq, { ok: true, value: event.payload }, at);
      return { value: event.payload, position };
    });
  }

  finish(lease: Lease, outcome: Outcome, at: number): void {
    this.fenced(lease, () => {
      if (outcome.ok) {
        this.end(lease.runId, "completed", at);
        this.run("UPDATE runs SET output = ? WHERE id = ?", outcome.value, lease.runId);
        this.log(lease.runId, at, "run_completed");
      } else {
        this.end(lease.runId, "failed", at);
        this.run("UPDATE runs SET error = ? WHERE id = ?", JSON.stringify(outcome.error), lease.runId);
        this.log(lease.runId, at, "run_failed", null, { error: outcome.error });
      }
    });
  }

  sendEvent(runId: string, name: string, payload: Encoded, at: number): boolean {
    return this.write(() => {
      if (isFinished(this.existing(runId).status)) return false;
      this.run("INSERT INTO events (run_id, name, payload, sent_at) VALUES (?, ?, ?, ?)", runId, name, payload, at);
      this.run(
        "UPDATE runs SET ready_at = min(coalesce(ready_at, ?), ?) WHERE id = ? AND status = 'waiting'",
        at,
        at,
        runId,
      );
      this.log(runId, at, "event", null, { name });
      return true;
    });
  }

  cancel(runId: string, at: number): boolean {
    return this.write(() => {
      if (isFinished(this.existing(runId).status)) return false;
      this.end(runId, "cancelled", at);
      this.log(runId, at, "run_cancelled");
      return true;
    });
  }

  resume(runId: string, at: number): void {
    this.write(() => {
      const reopen = callsToReopen(this.existing(runId), this.getCalls(runId));
      this.run("UPDATE calls SET status = 'open' WHERE run_id = ? AND status = 'abandoned'", runId);
      this.run(
        `UPDATE calls SET status = 'open', position = NULL, error = NULL, wake_at = NULL, failures = 0, interruptions = 0
         WHERE run_id = ? AND seq IN (SELECT value FROM json_each(?))`,
        runId,
        JSON.stringify(reopen),
      );
      this.run(
        "UPDATE runs SET status = 'queued', error = NULL, finished_at = NULL, ready_at = ? WHERE id = ?",
        at,
        runId,
      );
      this.log(runId, at, "run_resumed");
    });
  }

  close(): void {
    if (this.db.isOpen) this.db.close();
  }

  private migrate(): void {
    this.write(() => {
      if (!this.isEmpty()) return;
      this.db.exec(SCHEMA);
      this.db.exec(`PRAGMA user_version = ${VERSION}`);
    });
  }

  private isEmpty(): boolean {
    const version = this.get("PRAGMA user_version")?.user_version;
    if (version === VERSION) return false;
    if (version !== 0) {
      throw new Error(`This file was written by another version of Waymark (format ${String(version)})`);
    }
    if (this.get("SELECT 1 FROM sqlite_schema")) throw new Error("This file is a database of something else");
    return true;
  }

  private write<T>(change: () => T): T {
    // IMMEDIATE takes the write lock now, so what is read inside cannot be outdated when it is acted on.
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = change();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      // SQLite has already rolled back after some errors, such as a full disk.
      if (this.db.isTransaction) this.db.exec("ROLLBACK");
      throw error;
    }
  }

  private fenced<T>(lease: Lease, change: () => T): T {
    return this.write(() => {
      this.verify(lease);
      return change();
    });
  }

  private existing(runId: string): RunRecord {
    const run = this.getRun(runId);
    if (!run) throw new RunNotFoundError(runId);
    return run;
  }

  private interrupt(runId: string): void {
    this.run(
      `UPDATE calls SET status = 'open', interruptions = interruptions + 1 WHERE run_id = ? AND status = 'running'`,
      runId,
    );
  }

  private openCall(runId: string, seq: number): CallRecord {
    const row = this.get(
      `SELECT ${CALL} FROM calls WHERE run_id = ? AND seq = ? AND status IN ('open', 'running')`,
      runId,
      seq,
    );
    if (!row) throw new Error(`Call ${seq} is not open`);
    return toCall(row);
  }

  private recordOutcome(runId: string, seq: number, outcome: Outcome, at: number): number {
    this.openCall(runId, seq);
    const last = this.get("SELECT max(position) AS position FROM calls WHERE run_id = ?", runId);
    const position = ((last?.position as number | null) ?? -1) + 1;
    this.run(
      `UPDATE calls SET status = ?, position = ?, result = ?, error = ?, wake_at = NULL WHERE run_id = ? AND seq = ?`,
      outcome.ok ? "done" : "failed",
      position,
      outcome.ok ? outcome.value : null,
      outcome.ok ? null : JSON.stringify(outcome.error),
      runId,
      seq,
    );
    if (outcome.ok) this.log(runId, at, "done", seq);
    else this.log(runId, at, "failed", seq, { error: outcome.error });
    return position;
  }

  private end(runId: string, status: RunStatus, at: number): void {
    this.run("UPDATE calls SET status = 'abandoned' WHERE run_id = ? AND status IN ('open', 'running')", runId);
    this.run(
      "UPDATE runs SET status = ?, finished_at = ?, ready_at = NULL, worker = NULL WHERE id = ?",
      status,
      at,
      runId,
    );
  }

  private log(runId: string, at: number, type: LogType, seq: number | null = null, detail: object = {}): void {
    this.run(
      "INSERT INTO log (run_id, at, type, seq, detail) VALUES (?, ?, ?, ?, ?)",
      runId,
      at,
      type,
      seq,
      JSON.stringify(detail),
    );
  }

  private prepare(sql: string): StatementSync {
    let statement = this.statements.get(sql);
    if (!statement) this.statements.set(sql, (statement = this.db.prepare(sql)));
    return statement;
  }

  private get(sql: string, ...values: SQLInputValue[]): Record<string, unknown> | undefined {
    return this.prepare(sql).get(...values);
  }

  private all(sql: string, ...values: SQLInputValue[]): Record<string, unknown>[] {
    return this.prepare(sql).all(...values);
  }

  private run(sql: string, ...values: SQLInputValue[]): { changes: number | bigint } {
    return this.prepare(sql).run(...values);
  }
}

function parseError<T extends { error: StoredError | null }>(row: Record<string, unknown> | undefined): T {
  const { error, ...rest } = row as unknown as Row<T>;
  return { ...rest, error: error === null ? null : (JSON.parse(error) as StoredError) } as unknown as T;
}

const toRun = (row: Record<string, unknown> | undefined): RunRecord => parseError<RunRecord>(row);
const toCall = (row: Record<string, unknown>): CallRecord => parseError<CallRecord>(row);
