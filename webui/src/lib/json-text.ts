// The text of a JSON value, indented for a reader. It works on the text and
// not on a parsed value: a parse rounds a whole number above 2^53.

/** A string, a mark of the structure, or a number or a word. */
const TOKENS = /"[^"\\]*(?:\\.[^"\\]*)*"|[{}[\],:]|[^\s{}[\],:"]+/g;

const INDENT = '  ';
/** Layout tuning: a member that is deeper keeps this indentation. A higher
 * number makes the lines of a deep value longer. */
const DEEPEST_INDENT = 20;

const opens = (token: string | undefined): boolean => token === '{' || token === '[';
const closes = (token: string | undefined): boolean => token === '}' || token === ']';

/** `text`, one strict JSON text, with one member or element on each line.
 * Every string and every number stays as it is written. */
export function indentedJson(text: string): string {
  const tokens = text.match(TOKENS) ?? [];
  let depth = 0;
  const newLine = (): string => `\n${INDENT.repeat(Math.min(depth, DEEPEST_INDENT))}`;
  const written = tokens.map((token, at) => {
    if (opens(token)) {
      if (closes(tokens[at + 1])) {
        return token;
      }
      depth += 1;
      return `${token}${newLine()}`;
    }
    if (closes(token)) {
      if (opens(tokens[at - 1])) {
        return token;
      }
      depth -= 1;
      return `${newLine()}${token}`;
    }
    if (token === ',') {
      return `${token}${newLine()}`;
    }
    return token === ':' ? ': ' : token;
  });
  return written.join('');
}
