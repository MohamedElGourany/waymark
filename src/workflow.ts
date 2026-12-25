import type { Duration } from "./clock.js";
import type { Json } from "./json.js";
import type { StepOptions } from "./retry.js";

/** What a step function is given. */
export interface Attempt {
  /**
   * Fires when the attempt's result is no longer wanted: after the timeout, when
   * the run is cancelled, when the worker stops, or when another worker took over.
   */
  signal: AbortSignal;
  /** 1 for the first attempt. Attempts cut short by a crash count too. */
  number: number;
  /** The same for every attempt of this step, and different for every other step and run. */
  idempotencyKey: string;
}

export interface Context {
  readonly runId: string;
  /**
   * Runs `run` and records its result. When the workflow is replayed, the
   * recorded result is returned and `run` is not called. It can run more than
   * once if it fails or if the process dies before the result is recorded.
   *
   * Throws `StepError` when the step has failed for good.
   */
  step<T>(name: string, run: (attempt: Attempt) => T | Promise<T>, options?: StepOptions): Promise<T>;
  /** Waits without holding a worker. The wake-up time is recorded, so a restart does not start it over. */
  sleep(duration: Duration): Promise<void>;
  /**
   * Waits for `client.sendEvent(runId, name, payload)` without holding a worker.
   * An event sent earlier counts too, and each event is used once. The payload
   * comes from outside, so check it. Throws `EventTimeoutError` after `timeout`.
   */
  waitForEvent(name: string, options?: { timeout?: Duration }): Promise<Json>;
}

export interface Workflow<Input, Output> {
  readonly name: string;
  readonly run: (ctx: Context, input: Input) => Promise<Output>;
}

/** Any workflow, whatever its input and output. */
export type AnyWorkflow = Workflow<never, unknown>;

/**
 * Defines a workflow. Its code runs again from the top after every wait and
 * every restart, so it must make the same `ctx` calls in the same order each
 * time: anything that can differ, such as the time, random numbers, requests
 * and files, belongs in a step.
 */
export function workflow<Input = undefined, Output = void>(
  name: string,
  run: (ctx: Context, input: Input) => Promise<Output>,
): Workflow<Input, Output> {
  checkName(name, "workflow");
  return { name, run };
}

export function checkName(name: string, of: string): void {
  // Names are printed in terminals and in error messages.
  if (typeof name !== "string" || !/^[^\p{Cc}]{1,200}$/u.test(name)) {
    throw new TypeError(`The name of a ${of} must be 1 to 200 printable characters`);
  }
}
