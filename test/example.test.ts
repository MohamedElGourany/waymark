import { type ChildProcess, execFile, spawn } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import Anthropic from "@anthropic-ai/sdk";
import { afterEach, describe, expect, it } from "vitest";
import { research } from "../examples/research/agent.js";
import { ClaudeModel } from "../examples/research/claude.js";
import { stubModel } from "../examples/research/stub.js";
import { PermanentError } from "../src/errors.js";
import { finish, newFile, setup, until } from "./helpers.js";

const main = fileURLToPath(new URL("../examples/research/main.ts", import.meta.url));
const sources = join(dirname(main), "sources");

describe("research example, as a program", () => {
  let child: ChildProcess | undefined;
  afterEach(() => void child?.kill("SIGKILL"));

  it("continues after kill -9 and waits for approval across restarts", { timeout: 30_000 }, async () => {
    const out = mkdtempSync(join(tmpdir(), "waymark-example-"));
    const env = { ...process.env, ANTHROPIC_API_KEY: "", RESEARCH_OUT: out, RESEARCH_DELAY_MS: "60" };
    const start = () => {
      let text = "";
      child = spawn(process.execPath, ["--no-warnings", main], { env, stdio: ["ignore", "pipe", "inherit"] });
      child.stdout?.on("data", (data) => (text += String(data)));
      return () => text;
    };
    const log = join(out, "model-calls.log");
    const calls = () => (existsSync(log) ? readFileSync(log, "utf8").trim().split("\n") : []);

    start();
    await until(() => calls().length >= 4);
    child?.kill("SIGKILL");
    const second = start();
    await until(() => second().includes("The draft waits for you"), 15_000);
    child?.kill("SIGKILL");
    // The plan was recorded before the kill, so it was not asked for again.
    expect(calls().filter((call) => call === "plan")).toHaveLength(1);
    const before = calls().length;

    await promisify(execFile)(process.execPath, ["--no-warnings", main, "approve"], { env });
    const third = start();
    await until(() => third().includes("Done after"), 15_000);
    expect(calls()).toHaveLength(before);
    expect(readFileSync(join(out, "report.md"), "utf8")).toContain("# Reopening the Larkwood tram");
  });
});

describe("research agent", () => {
  it("revises the report when asked, and ignores a malformed review", async () => {
    const env = setup();
    const job = research({ model: stubModel(0), sources, output: newFile() });
    const { id } = env.client.start(job, { question: "?" });
    env.client.sendEvent(id, "review", "looks good");
    env.client.sendEvent(id, "review", { approved: false, changes: "name the price" });
    env.client.sendEvent(id, "review", { approved: true });
    await finish(env, id, env.worker({ workflows: [job] }));
    const { report, read } = await env.client.result(job, id);
    expect(report.body).toContain("Changed as asked: name the price");
    expect(read).toHaveLength(5);
  });

  it("opens only files from the list, whatever the model asks for", async () => {
    const env = setup();
    const model = { ...stubModel(0), plan: async () => ({ sources: ["../../../package.json", "/etc/passwd", "costs-2025.md"] }) };
    const job = research({ model, sources, output: newFile() });
    const { id } = env.client.start(job, { question: "?" });
    env.client.sendEvent(id, "review", { approved: true });
    await finish(env, id, env.worker({ workflows: [job] }));
    expect((await env.client.result(job, id)).read).toEqual(["costs-2025.md", "bus-line-4.md", "grant-rules.md"]);
  });
});

describe("ClaudeModel", () => {
  const signal = new AbortController().signal;

  /** The real SDK, with only the network replaced. */
  function stubbed(status: number, reply: object) {
    const requests: Record<string, unknown>[] = [];
    const client = new Anthropic({
      apiKey: "test",
      baseURL: "https://api.example",
      maxRetries: 0,
      fetch: async (_url, init) => {
        requests.push(JSON.parse(String(init?.body)) as Record<string, unknown>);
        const message = { id: "m", type: "message", role: "assistant", model: "m", usage: { input_tokens: 1, output_tokens: 1 } };
        return Response.json(status === 200 ? { ...message, ...reply } : reply, { status });
      },
    });
    return { model: new ClaudeModel(client, "some-model"), requests };
  }
  const answer = (value: unknown, stop_reason = "end_turn") => ({ stop_reason, content: [{ type: "text", text: JSON.stringify(value) }] });

  it("sends the schema and the source, and returns the parsed answer", async () => {
    const { model, requests } = stubbed(200, answer({ note: "4.2 million" }));
    expect(await model.read("Worth it?", "costs.md", "It costs 4.2 million.", signal)).toEqual({ note: "4.2 million" });
    expect(requests).toHaveLength(1);
    expect(requests[0]).toMatchObject({ model: "some-model", output_config: { format: { type: "json_schema" } } });
    expect(JSON.stringify(requests[0])).toContain("It costs 4.2 million.");
  });

  it.each([
    [401, true],
    [400, true],
    [429, false],
    [529, false],
  ])("turns status %i into an error that is permanent: %s", async (status, permanent) => {
    const { model } = stubbed(status, { type: "error", error: { type: "some_error", message: "no" } });
    const error = await model.plan("?", [], signal).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(Error);
    expect(error instanceof PermanentError).toBe(permanent);
  });

  it("does not retry a refusal, but does retry an answer that was cut off", async () => {
    const refused = await stubbed(200, answer({ sources: [] }, "refusal")).model.plan("?", [], signal).catch((e: unknown) => e);
    expect(refused).toBeInstanceOf(PermanentError);
    const cut = await stubbed(200, answer({ sources: [] }, "max_tokens")).model.plan("?", [], signal).catch((e: unknown) => e);
    expect(cut).not.toBeInstanceOf(PermanentError);
    expect((cut as Error).message).toContain("incomplete");
  });
});
