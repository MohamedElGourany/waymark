import { readdir, readFile, rename, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { type Attempt, type Json, type StepOptions, workflow } from "waymark";
import { z } from "zod";
import type { Note, Report, ResearchModel } from "./model.ts";

const reviewSchema = z.object({ approved: z.boolean(), changes: z.string().optional() });
const ROUNDS = 3;
const PER_ROUND = 3;

interface Setting {
  model: ResearchModel;
  sources: string;
  /** Where the approved report goes. */
  output: string;
}

/** Reads until it knows enough, writes a report, and publishes it once a person has approved it. */
export const research = ({ model, sources, output }: Setting) =>
  workflow("research", async (ctx, { question }: { question: string }): Promise<{ report: Report; read: string[] }> => {
    const ask = <T>(name: string, run: (signal: AbortSignal) => Promise<T>): Promise<T> => {
      const options: StepOptions = { attempts: 4, timeout: "2m" };
      return ctx.step(name, ({ signal }: Attempt) => run(signal), options);
    };

    const catalogue = await ctx.step("list sources", async () => (await readdir(sources)).toSorted());
    // The model picks the files, so its answer is checked against the list before anything is opened.
    const pick = (names: string[], from: string[]): string[] => from.filter((name) => names.includes(name)).slice(0, PER_ROUND);

    const notes: Note[] = [];
    let next = pick((await ask("plan", (signal) => model.plan(question, catalogue, signal))).sources, catalogue);
    for (let round = 1; round <= ROUNDS && next.length > 0; round++) {
      notes.push(
        ...(await Promise.all(
          next.map(async (source) => {
            const { note } = await ask(`read ${source}`, async (signal) =>
              model.read(question, source, await readFile(join(sources, source), "utf8"), signal),
            );
            return { source, text: note };
          }),
        )),
      );
      const unread = catalogue.filter((name) => !notes.some(({ source }) => source === name));
      next = pick((await ask("review notes", (signal) => model.review(question, notes, unread, signal))).sources, unread);
    }

    const changes: string[] = [];
    for (;;) {
      const report = await ask("write report", (signal) => model.write(question, notes, changes, signal));
      let review: z.infer<typeof reviewSchema> | undefined;
      while (!review) review = parseReview(await ctx.waitForEvent("review", { timeout: "7d" }));
      if (!review.approved) {
        changes.push(review.changes ?? "Please improve it.");
        continue;
      }
      await ctx.step("publish", async ({ number }) => {
        // Can run twice, if the process dies right after the rename. Writing the same file again does no harm.
        const temporary = `${output}.${number}.tmp`;
        await writeFile(temporary, `# ${report.title}\n\n${report.body}\n`);
        await rename(temporary, output);
      });
      return { report, read: notes.map(({ source }) => source) };
    }
  });

const parseReview = (event: Json): z.infer<typeof reviewSchema> | undefined => reviewSchema.safeParse(event).data;
