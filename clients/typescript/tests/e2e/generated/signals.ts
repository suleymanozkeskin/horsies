// The wire schemas and signals of the palette (the same definitions as the Python palette).

import { Patch, definePublishedValue, defineSignal, h } from "../../../perennial/src/index.ts";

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

/** The signals of the palette, as another program declares them: with a match key. A generated case sends and waits with
 * a key and with none, and the engine keeps the two forms of one name apart. */
export const KeyedGenNote = defineSignal({
  name: GenNote.name,
  payload: GenNotePayloadSchema,
  bufferLimit: SIGNAL_BUFFER_LIMITS.GenNote,
  matchKey: "REQUIRED",
});

export const KeyedGenTight = defineSignal({
  name: GenTight.name,
  payload: GenTightPayloadSchema,
  bufferLimit: SIGNAL_BUFFER_LIMITS.GenTight,
  matchKey: "REQUIRED",
});

export const KeyedGenAsk = defineSignal({
  name: GenAsk.name,
  payload: GenAskPayloadSchema,
  reply: h.string(),
  bufferLimit: SIGNAL_BUFFER_LIMITS.GenAsk,
  matchKey: "REQUIRED",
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
