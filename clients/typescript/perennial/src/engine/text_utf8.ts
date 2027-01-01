// A key or a name text that UTF-8 cannot encode.
//
// A text with a lone surrogate has no UTF-8 bytes. The native layer would replace it with U+FFFD and change the key,
// so a call refuses it before it is built: `InvalidCall` with `TEXT_NOT_UTF8` and the field that holds the text.

import type { Once } from "../api/types.ts";
import type { OnceInternal } from "./definitions.ts";

/** The text of a key, or `undefined` when the call has no key. */
export function onceKeyText(key: Once | undefined): string | undefined {
  // SAFETY: public branded handle was constructed by this package with its internal metadata.
  return key === undefined ? undefined : (key as unknown as OnceInternal)._key;
}

/** `true` when `text` has a lone surrogate (a UTF-16 surrogate with no pair). */
export function hasLoneSurrogate(text: string): boolean {
  return /\p{Surrogate}/u.test(text);
}

/** The refusal of one text that UTF-8 cannot encode: the argument and its message. */
export interface TextNotUtf8 {
  readonly field: string;
  readonly message: string;
}

/** The first text of `texts` that UTF-8 cannot encode, or `undefined` when every text can be encoded. A text that
 * is `undefined` or `null` is absent and is not checked. Keys are the argument names, in the order of checking. */
export function firstTextNotUtf8(texts: Readonly<Record<string, string | null | undefined>>): TextNotUtf8 | undefined {
  for (const field in texts) {
    if (!Object.hasOwn(texts, field)) {
      continue;
    }

    const refused = textNotUtf8(field, texts[field]);

    if (refused !== undefined) {
      return refused;
    }
  }

  return undefined;
}

/** The refusal of the text of `field` when UTF-8 cannot encode it, or `undefined`. A text that is `undefined` or `null`
 * is absent and is not checked. Pure. */
export function textNotUtf8(field: string, text: string | null | undefined): TextNotUtf8 | undefined {
  return text !== undefined && text !== null && hasLoneSurrogate(text)
    ? { field, message: `${field} has a character that UTF-8 cannot encode (a lone surrogate)` }
    : undefined;
}
