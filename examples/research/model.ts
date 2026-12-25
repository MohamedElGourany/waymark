export interface Note {
  source: string;
  text: string;
}

export interface Report {
  title: string;
  body: string;
}

/** The questions the agent asks a language model. Each answer costs money, so none should be asked twice. */
export interface ResearchModel {
  plan(question: string, catalogue: string[], signal: AbortSignal): Promise<{ sources: string[] }>;
  read(question: string, source: string, text: string, signal: AbortSignal): Promise<{ note: string }>;
  review(question: string, notes: Note[], unread: string[], signal: AbortSignal): Promise<{ sources: string[] }>;
  write(question: string, notes: Note[], changes: string[], signal: AbortSignal): Promise<Report>;
}
