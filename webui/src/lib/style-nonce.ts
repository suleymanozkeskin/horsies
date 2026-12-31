// The nonce of this page for the style elements that a library adds.

import { setNonce } from 'get-nonce';

/**
 * Gives `nonce` to the scroll lock of the dialogs: an open dialog stops the
 * scroll of the page behind it with a style element, and the content policy of
 * the page allows one with this nonce only. `null`: the page has no policy.
 */
export function giveStyleNonce(nonce: string | null): void {
  if (nonce !== null) {
    setNonce(nonce);
  }
}
