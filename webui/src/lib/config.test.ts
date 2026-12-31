// The config of the page, from the `<meta>` element that the server writes into the served index.

import { afterEach, describe, expect, it } from 'vitest';

import { readUiConfig } from '@/lib/config';

function writeConfig(text: string): void {
  const element = document.createElement('meta');
  element.name = '__PERENNIAL_UI__';
  element.content = text;
  document.head.append(element);
}

describe('readUiConfig', () => {
  afterEach(() => {
    document.head.replaceChildren();
  });

  it('gives the paths of the root when the page has no element, as with the dev server', () => {
    expect(readUiConfig()).toEqual({ basePath: '/', apiBase: '/api', styleNonce: null });
  });

  it('reads the mount path, the API path and the nonce of the element', () => {
    writeConfig('{"basePath": "/ops", "apiBase": "/ops/api", "styleNonce": "a1b2"}');
    expect(readUiConfig()).toEqual({ basePath: '/ops', apiBase: '/ops/api', styleNonce: 'a1b2' });
  });
});
