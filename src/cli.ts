#!/usr/bin/env node
import { existsSync, realpathSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { type Clock, systemClock } from "./clock.js";
import type { RunStatus } from "./store.js";

const USAGE = `Usage: waymark <command> <database> ...

  list    <database> [--workflow <name>] [--status <status>]   the newest runs
  inspect <database> <run> [--json]                            a run as a timeline
  send    <database> <run> <event> [<json>]                    hand an event to a run
  cancel  <database> <run>                                     end a run
  resume  <database> <run>                                     continue a failed run
`;

const STATUSES: readonly string[] = ["queued", "running", "waiting", "completed", "failed", "cancelled"];

export interface Surroundings {
  out: (text: string) => void;
  err: (text: string) => void;
  clock?: Clock;
}

/** Runs one command and returns the exit code. */
export async function main(args: string[], { out, err, clock = systemClock }: Surroundings): Promise<number> {
  try {
    const { values, positionals } = parseArgs({
      args,
      allowPositionals: true,
      options: {
        workflow: { type: "string" },
        status: { type: "string" },
        json: { type: "boolean", default: false },
        help: { type: "boolean", short: "h", default: false },
      },
    });
    const [command, file, runId, event, payload] = positionals;
    if (values.help) {
      out(USAGE);
      return 0;
    }
    const known = ["list", "inspect", "send", "cancel", "resume"].includes(command ?? "");
    if (!known || !file || (command !== "list" && !runId) || (command === "send" && !event)) {
      err(USAGE);
      return 2;
    }
    if (values.status !== undefined && !STATUSES.includes(values.status)) {
      throw new Error(`Unknown status "${values.status}". Use one of ${STATUSES.join(", ")}`);
    }
    // Opening would create it, which only hides a typo.
    if (!existsSync(file)) throw new Error(`There is no file ${file}`);

    // Loaded late, so that --help works without touching SQLite and its warning can be left out below.
    const [{ SqliteStore }, { Client }, { span }] = await Promise.all([
      import("./sqlite-store.js"),
      import("./client.js"),
      import("./timeline.js"),
    ]);
    const store = new SqliteStore(file);
    try {
      const client = new Client(store, { clock });
      if (command === "list") {
        const options = {
          ...(values.workflow === undefined ? {} : { workflow: values.workflow }),
          ...(values.status === undefined ? {} : { status: values.status as RunStatus }),
        };
        for (const run of client.list(options)) {
          out(`${run.id}  ${run.status.padEnd(9)}  ${span(Math.max(0, clock.now() - run.createdAt))} ago  ${run.workflow}\n`);
        }
      } else if (command === "inspect") {
        const id = runId as string;
        const all = () => ({ run: client.get(id), calls: store.getCalls(id), log: store.getLog(id) });
        out(`${values.json ? JSON.stringify(all(), null, 2) : client.inspect(id)}\n`);
      } else if (command === "resume") {
        client.resume(runId as string);
        out("The run is queued again.\n");
      } else {
        const id = runId as string;
        const changed = command === "cancel" ? client.cancel(id) : client.sendEvent(id, event as string, parse(payload));
        if (!changed) throw new Error(`Run ${id} is already ${client.get(id).status}`);
        out(command === "cancel" ? "The run is cancelled.\n" : "The event is sent.\n");
      }
      return 0;
    } finally {
      store.close();
    }
  } catch (error) {
    err(`waymark: ${error instanceof Error ? error.message : String(error)}\n`);
    return 1;
  }
}

function parse(payload = "null"): unknown {
  try {
    return JSON.parse(payload);
  } catch {
    throw new Error(`The payload is not JSON: ${payload}. Text needs its own quotes, as in '"yes"'`);
  }
}

if (process.argv[1] !== undefined && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  // Node 22 calls its SQLite module experimental on every start. The README says so once, which is enough.
  process.removeAllListeners("warning");
  process.on("warning", (warning) => {
    if (!(warning.name === "ExperimentalWarning" && warning.message.includes("SQLite"))) console.error(warning.stack);
  });
  process.exitCode = await main(process.argv.slice(2), {
    out: (text) => void process.stdout.write(text),
    err: (text) => void process.stderr.write(text),
  });
}
