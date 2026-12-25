import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { main } from "../src/cli.js";
import { ManualClock } from "../src/clock.js";
import { SqliteStore } from "../src/sqlite-store.js";
import { workflow } from "../src/workflow.js";
import { newFile, setup } from "./helpers.js";

const clock = new ManualClock();

const run = async (...args: string[]) => {
  let [out, err] = ["", ""];
  const code = await main(args, { out: (text) => (out += text), err: (text) => (err += text), clock });
  return { code, out, err };
};

const report = workflow("report", async (ctx) => {
  const draft = await ctx.step(
    "draft",
    ({ number }) => (number === 1 ? Promise.reject(new Error("over\u001b[31mloaded")) : { text: "Trams \u009bare back" }),
    { backoff: { first: "2s", jitter: 0 } },
  );
  await ctx.sleep("1h");
  const ok = await ctx.waitForEvent("approve", { timeout: "2d" });
  return { draft, ok };
});

async function example() {
  const file = newFile();
  const env = setup(new SqliteStore(file));
  const { id } = env.client.start(report, undefined, { key: "monday" });
  const visit = () => env.worker({ workflows: [report], name: "w1" }).drain();
  await visit();
  env.clock.advance("2s");
  await visit();
  env.clock.advance("1h");
  await visit();
  return { file, id, env, visit };
}

describe("command line", () => {
  it("prints a run as a timeline", async () => {
    const { file, id, env, visit } = await example();
    env.clock.advance("26h");
    clock.advance(env.clock.now() - clock.now());
    expect(await run("send", file, id, "approve", '{"by":"Sam"}')).toMatchObject({ code: 0 });
    await visit();
    const { out, code } = await run("inspect", file, id);
    expect(code).toBe(0);
    const [facts = "", lines = ""] = out.split("\n\n");
    expect(facts).toContain("key       monday\nstatus    completed after 1d 03h\ncreated   2026-01-01 00:00:00 UTC");
    expect(lines.trimEnd().split("\n").map((line) => line.replace(/ +/g, " ").trim())).toEqual([
      "+0.000s run created",
      "+0.000s worker w1 took the run",
      "+0.000s draft started",
      "+0.000s draft failed, next attempt in 2.0s: Error: over [31mloaded",
      "+0.000s waiting, no worker needed",
      "+2.0s worker w1 took the run",
      "+2.0s draft started, attempt 2",
      '+2.0s draft done after 0.000s {"text":"Trams are back"}',
      "+2.0s sleep sleeps for 1h 00m",
      "+2.0s waiting, no worker needed",
      "+1h 00m worker w1 took the run",
      "+1h 00m sleep woke up",
      "+1h 00m approve waits for this event, at most 2d 00h",
      "+1h 00m waiting, no worker needed",
      '+1d 03h event "approve" sent',
      "+1d 03h worker w1 took the run",
      '+1d 03h approve received after 1d 02h {"by":"Sam"}',
      "+1d 03h run completed",
    ]);
    expect(out).not.toMatch(/[\u001b\u009b]/);
  });

  it("lists, cancels and refuses politely", async () => {
    const { file, id } = await example();
    expect((await run("list", file)).out).toMatch(new RegExp(`^${id}  waiting    .* ago  report\n$`));
    expect((await run("list", file, "--status", "failed")).out).toBe("");
    expect(await run("list", file, "--status", "odd")).toMatchObject({ code: 1, err: expect.stringContaining("odd") });
    expect(await run("resume", file, id)).toMatchObject({ code: 1, err: expect.stringContaining("only failed runs") });
    expect(await run("send", file, id, "approve", "yes")).toMatchObject({ code: 1, err: expect.stringContaining("not JSON") });
    expect(await run("cancel", file, id)).toMatchObject({ code: 0 });
    expect(await run("cancel", file, id)).toMatchObject({ code: 1, err: `waymark: Run ${id} is already cancelled\n` });
    expect(await run("inspect", file, "nope")).toMatchObject({ code: 1, err: "waymark: There is no run nope\n" });
    expect(JSON.parse((await run("inspect", file, id, "--json")).out)).toMatchObject({ run: { id }, calls: [{}, {}, {}] });
  });

  it("does not create a database for a mistyped path", async () => {
    const file = `${newFile()}.typo`;
    expect(await run("list", file)).toMatchObject({ code: 1, err: `waymark: There is no file ${file}\n` });
    expect(existsSync(file)).toBe(false);
    expect(await run()).toMatchObject({ code: 2 });
    expect(await run("--help")).toMatchObject({ code: 0, err: "" });
  });

  it("runs as a program, without warnings", async () => {
    const { file, id } = await example();
    const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
    const out = execFileSync(process.execPath, [cli, "inspect", file, id], { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    expect(out).toContain("workflow  report");
  });
});
