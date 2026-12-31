// The style element of an open dialog has the nonce of the page. Without it, the content policy of the page blocks the
// element, and the page behind the dialog scrolls.

import { render } from '@testing-library/react';
import { describe, expect, it } from 'vitest';

import { Dialog, DialogContent, DialogDescription, DialogTitle } from '@/components/ui/dialog';
import { giveStyleNonce } from '@/lib/style-nonce';

const openDialog = () =>
  render(
    <Dialog open>
      <DialogContent>
        <DialogTitle>Cancel run</DialogTitle>
        <DialogDescription>It stops.</DialogDescription>
      </DialogContent>
    </Dialog>
  );

const styleOfTheLock = () => [...document.head.querySelectorAll('style')].filter(style => style.textContent.includes('data-scroll-locked'));

describe('giveStyleNonce', () => {
  it('gives the nonce of the page to the style element that an open dialog adds', () => {
    giveStyleNonce('a1b2');
    openDialog();
    expect(styleOfTheLock().map(style => style.getAttribute('nonce'))).toEqual(['a1b2']);
  });
});
