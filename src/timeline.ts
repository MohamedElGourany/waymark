import type { CallRecord, LogEntry, RunRecord } from "./store.js";

/** Prints a run as text: what it is, then one line for everything that happened to it. */
export function timeline(run: RunRecord, calls: CallRecord[], log: LogEntry[]): string {
  const time = (at: number): string => new Date(at).toISOString().replace("T", " ").replace(/\.\d+Z$/, " UTC");
  const facts: [string, string][] = [
    ["run", run.id],
    ["workflow", run.workflow],
    ["status", run.finishedAt === null ? run.status : `${run.status} after ${span(run.finishedAt - run.createdAt)}`],
    ["created", time(run.createdAt)],
  ];
  if (run.key !== null) facts.splice(2, 0, ["key", run.key]);
  if (run.status === "waiting") facts.push(["wakes up", run.readyAt === null ? "when an event arrives" : time(run.readyAt)]);
  if (run.input !== null) facts.push(["input", run.input]);
  if (run.output !== null) facts.push(["output", run.output]);
  if (run.error) facts.push(["error", `${run.error.name}: ${run.error.message}`]);

  const startedAt = new Map<number, number>();
  const lines = log.map((entry) => {
    const call = entry.seq === null ? undefined : calls[entry.seq];
    const begun = startedAt.get(entry.seq ?? -1);
    if (entry.type === "started" || entry.type === "called") startedAt.set(entry.seq ?? -1, entry.at);
    const took = begun === undefined ? 0 : entry.at - begun;
    return [`+${span(entry.at - run.createdAt)}`, call?.name ?? "", describe(entry, call, took)] as const;
  });
  const width = (column: 0 | 1): number => Math.min(40, Math.max(0, ...lines.map((line) => clean(line[column]).length)));
  const [times, names] = [width(0), width(1)];

  return [
    ...facts.map(([label, value]) => `${label.padEnd(9)} ${shorten(value, label === "error" ? 1000 : 200)}`),
    "",
    ...lines.map(([at, name, text]) => `${at.padStart(times)}  ${clean(name).padEnd(names)}  ${text}`.trimEnd()),
  ].join("\n");
}

function describe({ type, detail, at }: LogEntry, call: CallRecord | undefined, took: number): string {
  const error = (): string => {
    const { name, message } = detail.error as { name: string; message: string };
    return shorten(`${name}: ${message}`, 100);
  };
  const until = typeof detail.until === "number" ? span(detail.until - at) : undefined;
  switch (type) {
    case "created":
      return "run created";
    case "claimed": {
      const worker = clean(String(detail.worker));
      return detail.lostBy === undefined
        ? `worker ${worker} took the run`
        : `worker ${clean(String(detail.lostBy))} went silent, worker ${worker} took over`;
    }
    case "released":
      return "worker stopped and gave the run back";
    case "parked":
      return "waiting, no worker needed";
    case "called":
      if (call?.kind === "sleep") return `sleeps for ${until ?? "0s"}`;
      return until === undefined ? "waits for this event" : `waits for this event, at most ${until}`;
    case "started":
      return detail.attempt === 1 ? "started" : `started, attempt ${String(detail.attempt)}`;
    case "retry":
      return `failed, next attempt in ${until ?? "0s"}: ${error()}`;
    case "done":
      if (call?.kind === "sleep") return "woke up";
      return `${call?.kind === "event" ? "received" : "done"} after ${span(took)}${call?.result ? `  ${shorten(call.result, 60)}` : ""}`;
    case "failed":
      return `failed for good: ${error()}`;
    case "event":
      return `event "${clean(String(detail.name))}" sent`;
    case "run_completed":
      return "run completed";
    case "run_failed":
      return `run failed: ${error()}`;
    case "run_cancelled":
      return "run cancelled";
    case "run_resumed":
      return "run resumed";
  }
}

export function span(ms: number): string {
  if (ms < 60_000) return `${(ms / 1000).toFixed(ms < 1000 ? 3 : 1)}s`;
  const minutes = Math.floor(ms / 60_000);
  const hours = Math.floor(minutes / 60);
  const two = (value: number): string => String(value).padStart(2, "0");
  if (hours === 0) return `${minutes}m ${two(Math.floor(ms / 1000) % 60)}s`;
  if (hours < 24) return `${hours}h ${two(minutes % 60)}m`;
  return `${Math.floor(hours / 24)}d ${two(hours % 24)}h`;
}

/** Results and errors can hold model output, so nothing in them may steer the terminal. */
const clean = (text: string): string => text.replace(/[\p{Cc}\p{Cf}]+/gu, " ");

function shorten(text: string, length: number): string {
  const line = clean(text);
  return line.length > length ? `${line.slice(0, length - 1)}…` : line;
}
