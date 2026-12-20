// The wire schemas and signals of the palette (the same definitions as the Python palette).

import { Patch, definePublishedValue, defineSignal, h } from "../../../horsies/src/index.ts";

export const SIGNAL_BUFFER_LIMITS = { GenNote: 4, GenTight: 1, GenAsk: 4 } as const;

export const GenNotePayloadSchema = h.object({ text: h.string() });
export const GenTightPayloadSchema = h.object({ word: h.string() });
export const GenAskPayloadSchema = h.object({ question: h.string() });

export const GenNote = defineSignal({
  name: "gen_note",
  payload: GenNotePayloadSchema,
  bufferLimit: SIGNAL_BUFFER_LIMITS.GenNote,
});

export const GenTight = defineSignal({
  name: "gen_tight",
  payload: GenTightPayloadSchema,
  bufferLimit: SIGNAL_BUFFER_LIMITS.GenTight,
});

export const GenAsk = defineSignal({
  name: "gen_ask",
  payload: GenAskPayloadSchema,
  reply: h.string(),
  bufferLimit: SIGNAL_BUFFER_LIMITS.GenAsk,
});

export const GEN_PUBLISHED = definePublishedValue({
  name: "gen_published",
  value: h.object({ text: h.string() }),
});

export const GEN_PATCH = Patch("gen_patch");

export const RunInSchema = h.object({ text: h.string() });

export const RunSummarySchema = h.object({
  path: h.string(),
  entries: h.array(h.string()),
});
