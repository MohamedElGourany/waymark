# Waymark

A small TypeScript library for long AI jobs. When the process crashes or restarts, a job goes on where it stopped, and finished steps are not run or paid for again.

An agent that reads twenty documents, writes a report and waits two days for approval will meet a deploy, a crash or a full disk on the way. The usual answers are to start over or to run a workflow server. Waymark keeps the state in one SQLite file next to your code, and has no dependencies.

```ts
import { Client, SqliteStore, Worker, workflow } from "waymark";

const report = workflow("report", async (ctx, { topic }: { topic: string }) => {
  const plan = await ctx.step("plan", ({ signal }) => askModel(`Plan a report on ${topic}`, signal));

  const notes = await Promise.all(
    plan.sources.map((source) => ctx.step(`read ${source}`, ({ signal }) => summarise(source, signal), { timeout: "2m" })),
  );

  const draft = await ctx.step("write", ({ signal }) => write(notes, signal), { attempts: 5 });
  await ctx.waitForEvent("approved", { timeout: "7d" });
  await ctx.step("send", ({ idempotencyKey }) => sendMail(draft, { idempotencyKey }));
  return draft;
});

const store = new SqliteStore("jobs.db");
new Worker(store, { workflows: [report] }).start();

const client = new Client(store);
const { id } = client.start(report, { topic: "trams" }, { key: "trams-2026" }); // the same key never starts a second job
client.sendEvent(id, "approved"); // from any process, hours or days later
```

## Try it

You need Node.js 22.18 or newer. No API key is needed:

```sh
git clone https://github.com/MohamedElGourany/waymark
cd waymark && npm install
npm run example
```

This starts a [research agent](examples/research) that reads invented documents about a town's old tram line. A stand-in with fixed answers plays the model. Stop it with Ctrl+C, or kill it, and run the same command again:

```
$ npm run example
Started. Stop it whenever you like, with Ctrl+C or kill -9.
  model call  1  plan
  model call  2  read closure-2009.md
  model call  3  read costs-2025.md
  model call  4  read survey-2024.md
Killed

$ npm run example
Continuing, 4 model calls so far.
  model call  5  read closure-2009.md
  model call  6  review notes
```

The plan and two of the documents were finished, so they are not asked for again. The third had just failed and was waiting for its next attempt. At the end the agent waits for you, and you can stop it there too:

```sh
npm run example -- approve
npm run example -- reject "say what it costs per person"
npm run example -- inspect
```

`inspect` prints everything that happened (shortened here):

```
status    completed after 22.9s

+0.032s  plan                  started
  +1.2s  plan                  done after 1.2s  {"sources":["costs-2025.md","survey-2024.md","closure-2009.…
  +2.9s  read closure-2009.md  failed, next attempt in 0.822s: Error: 529 the model is overloaded
  +2.9s                        waiting, no worker needed
  +5.1s                        worker vm:16454:a233 took the run
  +5.1s  read closure-2009.md  started, attempt 2
  +6.7s  read closure-2009.md  done after 1.6s  {"note":"Ridership had dropped to 1,150 a day. Rails in Mil…
 +15.1s  review                waits for this event, at most 7d 00h
 +21.0s                        event "review" sent
 +22.9s  review                received after 7.8s  {"approved":true}
```

With `ANTHROPIC_API_KEY` set, the example uses Claude (`RESEARCH_MODEL`, `claude-sonnet-5-6` by default). That adapter is tested with the real SDK and a stubbed network. It has not been tried against the real API.

## What is guaranteed

**A step runs at least once. Its result is recorded at most once.**

- When `ctx.step` returns, the result is on disk. No later crash loses it, and the step does not run again.
- If the process dies after a step did its work and before the result is recorded, the step runs again. No library can close that gap, because your mail server and your database do not share a transaction.
- Two workers never both record a result for the same step. A worker that lost its job, for example because its machine slept, has its writes refused.
- After `cancel` returns, no more results are recorded for that run.

So a step with an effect on the outside world has to be safe to repeat. Every step gets an `idempotencyKey` that stays the same in every attempt and differs from every other step. Pass it on to services that accept one, as payment and mail services often do. Otherwise write in a way that can be repeated, such as replacing a file or an upsert with the key as id. If neither is possible, set `attempts: 1` and `maxInterruptions: 1`. The step then fails instead of running again, and you decide what to do.

## How it works

```mermaid
flowchart LR
  C[Client] -->|start, sendEvent, cancel| S[(SQLite file)]
  S -->|claim: lease and token| W1[Worker]
  S -->|claim| W2[Worker]
  W1 -->|result, only with the newest token| S
  W1 --> R{Replay}
  R -->|recorded step| D[stored result]
  R -->|new step| F[run it]
```

A workflow is a plain async function that starts from the top every time a worker picks it up. Recorded steps return their stored result at once, so the function quickly gets to the point where it stopped.

**Replays keep their order.** Results are given to the workflow one at a time, in the order they were first recorded, and the next one only when the code has gone as far as it can. Parallel branches therefore make their calls in the same order every time, `Promise.race` has the same winner, and the n-th call can be matched with the n-th recorded call. Step names need not be unique.

**Changed code is noticed.** If a call does not match the recorded one, the run fails and says what differs. Nothing recorded is touched:

```
Workflow "report" does not match what this run recorded. Call 2 was step "search", and now it is
step "fetch". The recorded results are kept. Put the old code back and resume the run, or give the
changed workflow a new name and start a new run
```

Waiting for anything other than `ctx` inside a workflow is refused too, usually the first time it runs rather than after a crash.

**One worker at a time.** A claim gives a worker a lease and a token that goes up by one each time. The worker renews the lease while it lives. If it goes silent, another one claims the run, and every write checks the token in the same transaction.

**Waiting costs nothing.** While a run only sleeps, waits for an event or pauses between attempts, it is a row with a wake-up time. No process has to stay up.

## Using it

| In a workflow | |
| --- | --- |
| `ctx.step(name, run, options)` | runs and records a step. `run` gets `{ signal, number, idempotencyKey }` |
| `ctx.sleep("3d")` | waits |
| `ctx.waitForEvent(name, { timeout })` | waits for `client.sendEvent`. An event sent earlier counts too. The payload comes from outside, so check it |

| Step option | Default | |
| --- | --- | --- |
| `attempts` | 3 | failures until the step fails for good. Throw `PermanentError` to skip the rest |
| `backoff` | `{ first: "1s", factor: 2, max: "1m", jitter: 0.5 }` | wait between attempts |
| `timeout` | none | aborts `signal` and counts as a failure |
| `maxInterruptions` | 10 | times the step may be cut short by a crash or a shutdown, so that a step that kills its worker cannot do so forever |

A step that failed for good throws `StepError`, which the workflow can catch. Results, inputs and events must be JSON. Anything that would come back different, such as a `Date`, is refused with its path: `The result of step "read".items[2].when is a Date`.

| On the client | |
| --- | --- |
| `start(workflow, input, { key })` | queues a run, once per key |
| `result(workflow, id)` | waits for the output |
| `sendEvent(id, name, payload)`, `cancel(id)` | |
| `resume(id)` | continues a failed run, after a fix or a topped-up account, and keeps finished steps |
| `inspect(id)` | the timeline |

`worker.stop()` lets steps under way finish and hands the runs back. Call it on `SIGTERM`. `worker.drain()` works until nothing is ready and returns, for scheduled jobs.

The same from a terminal: `npx waymark list jobs.db`, then `inspect`, `send`, `cancel` and `resume`.

To test your workflows, use `MemoryStore` and a `ManualClock`. `clock.advance("3d")` takes no time.

It is not on npm. Install it with `npm install github:MohamedElGourany/waymark`.

## How it is tested

- [One test](test/crash-points.test.ts) crashes a workflow at every single store call, just before and just after the change, and lets it recover.
- [Another](test/kill.test.ts) has three worker processes compete and kills them with `SIGKILL`, at random times and between random SQL statements, also inside transactions. SQLite triggers watch for a result that is written twice, independently of the library's own code.
- A frozen process (`SIGSTOP`) wakes up after its run was taken over and tries to go on.
- Both stores pass the same [contract tests](test/store.test.ts). Tests of days and timeouts use an injected clock.

`npm test` does 40 kills. A longer run, `WAYMARK_KILLS=300 npm run test:kill`, printed:

```
302 kills, 302 runs, 3926 outcomes recorded, 320 takeovers, 4149 step executions for 3322 steps
```

There are more executions than steps because of the kills and of failures the test adds on purpose.

## Limits

- One machine. SQLite's locks do not work reliably on network drives, and the leases compare times from one clock. The [store interface](src/store.ts) is small but synchronous, so a database server would need changes to it.
- Workflow code has to be repeatable: time, random numbers and requests belong in steps. Waymark compares the kind, name and order of calls, not their inputs. A changed prompt in a finished step is not noticed.
- If a worker's event loop is blocked for longer than the lease (30 seconds by default), its run goes to another worker and the step runs twice, with one result recorded.
- An attempt that ignores its `signal` goes on in the background after a timeout, next to the new attempt.
- `maxInterruptions` protects against a step that kills its worker. Workflow code between the steps that does so is tried again without end, so keep that code light.
- A cancelled run stops where it is. The workflow gets no chance to clean up.
- Finished runs stay in the file until you delete them. Results are stored as they are, not encrypted. A new file is readable by its owner only.
- A replay goes through all earlier steps, so a run with many thousands of them gets slow to wake.
- It uses Node's built-in SQLite module, which Node 22 still calls experimental and warns about. The alternative, `better-sqlite3`, is a native package to compile or download. The module is used in one file, behind the store interface.

## Development

```sh
npm test            # builds, then runs all tests, including those that kill processes
npm run typecheck
```

MIT licensed.
