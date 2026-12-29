import { describe, expect, it } from 'vitest';

import { indentedJson } from '@/lib/json-text';

describe('the text of a JSON value', () => {
  it('puts each member and each element on a line of its own', () => {
    expect(indentedJson('{"stage":"review","parts":[1,{"open":true}],"none":[],"empty":{}}')).toBe(
      [
        '{',
        '  "stage": "review",',
        '  "parts": [',
        '    1,',
        '    {',
        '      "open": true',
        '    }',
        '  ],',
        '  "none": [],',
        '  "empty": {}',
        '}',
      ].join('\n')
    );
  });

  // guarantee: E07p
  it('keeps every digit of a number that a double cannot hold', () => {
    expect(indentedJson('[9007199254740993, 1.50]')).toBe('[\n  9007199254740993,\n  1.50\n]');
  });

  it('does not read a mark inside a string as structure', () => {
    const text = '{"a, b: [":"say \\"{\\" \\\\"}';
    expect(indentedJson(text)).toBe('{\n  "a, b: [": "say \\"{\\" \\\\"\n}');
    expect(JSON.parse(indentedJson(text))).toEqual(JSON.parse(text));
  });

  it('gives a scalar as it is', () => {
    expect(['"review"', '-1.5e3', 'null', 'true'].map(indentedJson)).toEqual(['"review"', '-1.5e3', 'null', 'true']);
  });

  it('writes a value of the largest shown size and of any depth in bounded text', () => {
    const deep = `${'['.repeat(32_000)}${']'.repeat(32_000)}`;
    expect(indentedJson(deep).length).toBeLessThan(64_000 * 45);
  });
});
