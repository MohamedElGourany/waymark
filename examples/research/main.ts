// A research agent you can kill at any moment and start again. See the README, or run: npm run example
import { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";
import { Client, SqliteStore, Worker } from "waymark";
import { research } from "./agent.ts";
import { ClaudeModel } from "./claude.ts";
import type { ResearchModel } from "./model.ts";
import { stubModel } from "./stub.ts";

const QUESTION = "Should Larkwood reopen its tram line?";
const out = process.env.RESEARCH_OUT ?? join(import.meta.dirname, "out");
const files = { jobs: join(out, "jobs.db"), calls: join(out, "model-calls.log"), report: join(out, "report.md") };

/** Notes down every call when it begins, because that is when it starts to cost money. */
function counted(model: ResearchModel): ResearchModel {
  const count = (what: string): void => {
    appendFileSync(files.calls, `${what}\n`);
    console.log(`  model call ${String(paid()).padStart(2)}  ${what}`);
  };
  return {
    plan: (...args) => (count("plan"), model.plan(...args)),
    read: (...args) => (count(`read ${args[1]}`), model.read(...args)),
    review: (...args) => (count("review notes"), model.review(...args)),
    write: (...args) => (count("write report"), model.write(...args)),
  };
}

const paid = (): number => (existsSync(files.calls) ? readFileSync(files.calls, "utf8").trimEnd().split("\n").length : 0);

const [command = "run", ...words] = process.argv.slice(2);
if (command === "reset") {
  rmSync(out, { recursive: true, force: true });
  process.exit(0);
}
if (!["run", "approve", "reject", "inspect"].includes(command)) {
  console.error("Usage: npm run example [-- approve | reject <what to change> | inspect | reset]");
  process.exit(2);
}

mkdirSync(out, { recursive: true });
const store = new SqliteStore(files.jobs);
const client = new Client(store);
const useClaude = Boolean(process.env.ANTHROPIC_API_KEY);
const delay = Number(process.env.RESEARCH_DELAY_MS ?? 1200);
const job = research({
  model: counted(useClaude ? new ClaudeModel() : stubModel(delay)),
  sources: join(import.meta.dirname, "sources"),
  output: files.report,
});

if (command === "run") {
  // The key makes this one job: the first start creates it, and every later start finds it.
  await run(client.start(job, { question: QUESTION }, { key: "larkwood-tram" }));
} else {
  const [last] = client.list({ workflow: job.name });
  if (!last) console.log("Nothing was started yet. Run: npm run example");
  else if (command === "inspect") console.log(client.inspect(last.id));
  else {
    const review = { approved: command === "approve", changes: words.join(" ") || undefined };
    const sent = client.sendEvent(last.id, "review", review);
    console.log(sent ? "Sent. The agent picks it up as soon as it runs." : "This run is already finished.");
  }
}
store.close();

async function run({ id, created }: { id: string; created: boolean }): Promise<void> {
  console.log(`${QUESTION}  (${useClaude ? "with Claude" : "with a stand-in for the model"})`);
  console.log(created ? "Started. Stop it whenever you like, with Ctrl+C or kill -9." : `Continuing, ${paid()} model calls so far.`);

  if (client.get(id).status === "running") console.log("The last process did not say goodbye. Its lease ends within 3 seconds.");

  const worker = new Worker(store, { workflows: [job], lease: "3s" });
  const stopped = new AbortController();
  process.once("SIGINT", () => stopped.abort());
  worker.start();

  const waiting = setInterval(() => {
    if (client.get(id).status !== "waiting" || store.getCalls(id).at(-1)?.kind !== "event") return;
    clearInterval(waiting);
    const draft = store.getCalls(id).findLast((call) => call.name === "write report")?.result;
    const { title, body } = JSON.parse(draft ?? "{}") as { title: string; body: string };
    console.log(`\n${title}\n\n${body}\n`);
    console.log("The draft waits for you. In another terminal, or after Ctrl+C:");
    console.log('  npm run example -- approve\n  npm run example -- reject "say what it costs per person"\n');
  }, 100);

  try {
    const { report } = await client.result(job, id, { signal: stopped.signal });
    console.log(`Done after ${paid()} model calls: "${report.title}" is in ${files.report}`);
  } catch (error) {
    if (!stopped.signal.aborted) throw error;
    console.log("\nStopped. Run the same command to continue.");
  } finally {
    clearInterval(waiting);
    await worker.stop({ grace: "1s" });
  }
}
