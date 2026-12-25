import { setTimeout as sleep } from "node:timers/promises";
import type { ResearchModel } from "./model.ts";

const NOTES: Record<string, string> = {
  "costs-2025.md": "Building costs 4.2 million, running costs 610,000 a year.",
  "survey-2024.md": "58 percent would ride weekly, 21 percent every working day.",
  "closure-2009.md": "Ridership had dropped to 1,150 a day. Rails in Mill Street are still there.",
  "grant-rules.md": "A fund pays up to 60 percent of building, never running costs. Needs 2,000 passengers a day. Closes 31 March.",
  "bus-line-4.md": "The bus on the same route carries 1,900 a day and is full in the morning.",
};

/** Stands in for a language model, with fixed answers and the delays of a real one. The second call fails. */
export function stubModel(delay = 1200): ResearchModel {
  let calls = 0;
  const think = async (signal: AbortSignal, share = 1): Promise<void> => {
    const failing = ++calls === 2;
    await sleep(delay * share, undefined, { signal });
    if (failing) throw new Error("529 the model is overloaded");
  };
  return {
    async plan(_question, _catalogue, signal) {
      await think(signal);
      return { sources: ["costs-2025.md", "survey-2024.md", "closure-2009.md"] };
    },
    async read(_question, source, _text, signal) {
      await think(signal, 0.6 + (source.length % 4) / 4);
      return { note: NOTES[source] ?? "Nothing that helps." };
    },
    async review(_question, _notes, unread, signal) {
      await think(signal);
      return { sources: ["grant-rules.md", "bus-line-4.md"].filter((source) => unread.includes(source)) };
    },
    async write(_question, notes, changes, signal) {
      await think(signal, 2);
      const facts = notes.map(({ source, text }) => `- ${text} (${source})`);
      const answered = changes.map((change) => `\nChanged as asked: ${change}`);
      return {
        title: "Reopening the Larkwood tram",
        body: [
          "Worth applying for the grant, not yet worth building. The bus on the route is just short of the",
          "2,000 passengers a day the fund asks for, and nobody has said who pays the running costs.",
          "",
          ...facts,
          ...answered,
        ].join("\n"),
      };
    },
  };
}
