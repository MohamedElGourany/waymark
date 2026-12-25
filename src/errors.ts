/** What is kept of an error. The live code gets the same rebuilt error as a replay does. */
export interface StoredError {
  name: string;
  message: string;
  stack?: string;
  /** The step whose failure ended the run, if one did. */
  seq?: number;
}

/** Throw this from a step to fail it at once, without the remaining attempts. */
export class PermanentError extends Error {
  override name = "PermanentError";
}

/** A value cannot be stored as JSON. Never retried: the step would do its work again for nothing. */
export class SerializationError extends PermanentError {
  override name = "SerializationError";
}

/** An attempt took longer than the step's `timeout`. Also the reason on the step's AbortSignal. */
export class StepTimeoutError extends Error {
  override name = "StepTimeoutError";
}

/** A step failed for good. `cause` carries the name and message of the last error. */
export class StepError extends Error {
  override name = "StepError";

  constructor(
    readonly step: string,
    readonly seq: number,
    readonly attempts: number,
    cause: StoredError,
  ) {
    const tries = attempts === 1 ? "1 attempt" : `${attempts} attempts`;
    super(`Step "${step}" failed after ${tries}: ${cause.name}: ${cause.message}`, { cause: rebuild(cause) });
  }
}

/** No event arrived before the deadline of `ctx.waitForEvent`. */
export class EventTimeoutError extends Error {
  override name = "EventTimeoutError";

  constructor(readonly event: string) {
    super(`No "${event}" event arrived in time`);
  }
}

/** The workflow code no longer does what the recorded run did. */
export class NonDeterminismError extends Error {
  override name = "NonDeterminismError";
}

/** This worker no longer owns the run: another one took over, or the run was cancelled. */
export class LeaseLostError extends Error {
  override name = "LeaseLostError";

  constructor(runId: string) {
    super(`Run ${runId} is no longer held by this worker`);
  }
}

export class RunNotFoundError extends Error {
  override name = "RunNotFoundError";

  constructor(runId: string) {
    super(`There is no run ${runId}`);
  }
}

export class RunFailedError extends Error {
  override name = "RunFailedError";

  constructor(
    readonly runId: string,
    cause: StoredError,
  ) {
    super(`Run ${runId} failed: ${cause.name}: ${cause.message}`, { cause: rebuild(cause) });
  }
}

export class RunCancelledError extends Error {
  override name = "RunCancelledError";

  constructor(readonly runId: string) {
    super(`Run ${runId} was cancelled`);
  }
}

/** A key was used again with a different input. */
export class KeyConflictError extends Error {
  override name = "KeyConflictError";
}

export function describeError(error: unknown): StoredError {
  if (!(error instanceof Error)) return { name: "Error", message: String(error) };
  return {
    name: error.name,
    message: error.message,
    ...(error.stack ? { stack: error.stack } : {}),
    ...(error instanceof StepError ? { seq: error.seq } : {}),
  };
}

function rebuild(stored: StoredError): Error {
  const error = new Error(stored.message);
  error.name = stored.name;
  if (stored.stack) error.stack = stored.stack;
  return error;
}
