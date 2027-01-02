import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { CommandButton, Effect, type CommandButtonProps } from '@/components/views/command-button';
import { cancelTask } from '@/services/api';
import { renderWithQueries } from '@/test/render';

afterEach(() => {
  vi.unstubAllGlobals();
});

const show = (changes: Partial<CommandButtonProps> = {}): void => {
  renderWithQueries(
    <CommandButton
      label="Cancel"
      hint="h"
      access={{ kind: 'ALLOWED' }}
      isFinal
      subject="charge_card"
      title="Cancel charge_card"
      effects={<Effect is="ends">the task run ends as cancelled</Effect>}
      confirm="cancel the run"
      done="cancelled"
      send={request => cancelTask('x', request)}
      refreshKeys={['tasks']}
      {...changes}
    />
  );
};

const answered = (outcome: string) => () =>
  Promise.resolve(new Response(JSON.stringify({ command_id: 'c', outcome, at: '2026-12-23T10:00:00Z' }), { status: 200 }));
const refused = (status: number, code: string, detail: string) => () =>
  Promise.resolve(new Response(JSON.stringify({ code, detail }), { status }));

/** The server gives `answers` in their order. */
function stubAnswers(...answers: (() => Promise<Response>)[]) {
  const server = vi.fn<(url: string, init: RequestInit) => Promise<Response>>();
  answers.forEach(answer => server.mockImplementationOnce(answer));
  vi.stubGlobal('fetch', server);
  return { bodies: () => server.mock.calls.map(([, init]) => JSON.parse(String(init.body)) as { reason: string; command_id: string }) };
}

function sendWith(reason: string): void {
  fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
  fireEvent.change(screen.getByLabelText('reason'), { target: { value: reason } });
  fireEvent.click(screen.getByRole('button', { name: 'cancel the run' }));
}

const notice = async (): Promise<string> => (await screen.findByRole('status')).textContent ?? '';

describe('the button of a command', () => {
  it('draws nothing for a command that its subject does not take', () => {
    show({ access: { kind: 'NOT_OFFERED' } });
    expect(screen.queryByRole('button')).toBeNull();
  });

  it('says why a command is refused, takes the focus, and opens nothing', () => {
    show({ access: { kind: 'REFUSED', why: 'Your access is view only.' } });
    const button = screen.getByRole('button', { name: 'Cancel' });
    expect(button.getAttribute('aria-disabled')).toBe('true');
    expect(button.getAttribute('aria-description')).toBe('Your access is view only.');
    expect(button.hasAttribute('disabled')).toBe(false);
    fireEvent.click(button);
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  it('says what the command does, and takes no empty reason', () => {
    show();
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    const dialog = screen.getByRole('dialog', { name: 'Cancel charge_card' });
    expect(within(dialog).getByRole('list', { name: 'What it does' }).textContent).toBe('the task run ends as cancelled');
    const confirm = within(dialog).getByRole('button', { name: 'cancel the run' });
    expect(confirm.hasAttribute('disabled')).toBe(true);
    fireEvent.change(within(dialog).getByLabelText('reason'), { target: { value: '  ' } });
    expect(confirm.hasAttribute('disabled')).toBe(true);
  });

  it('sends nothing when the reader keeps the subject', async () => {
    const server = stubAnswers();
    show();
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    fireEvent.click(screen.getByRole('button', { name: 'keep it' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    expect(server.bodies()).toEqual([]);
  });

  it.each([
    ['done', answered('APPLIED'), /^cancelledcharge_card · /],
    ['had it already', answered('ALREADY_IN_TARGET_STATE'), /^cancelled alreadycharge_card$/],
    ['not known', refused(409, 'OUTCOME_UNKNOWABLE', 'the record is gone'), /^not known whether cancelledcharge_card · The first command can have been done/],
    ['refused', refused(409, 'RUN_ALREADY_ENDED', 'the run ended as COMPLETED'), /^not cancelledcharge_card · the run ended as COMPLETED$/],
  ])('closes and says that it is %s', async (_name, answer, words) => {
    stubAnswers(answer);
    show();
    sendWith(' stop ');
    expect(await notice()).toMatch(words);
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  });

  it.each([
    ['the commit reply is lost', refused(503, 'LOST_REPLY', 'the reply was lost')],
    ['no answer comes back', () => Promise.reject(new TypeError('failed'))],
  ])('repeats the same command when %s', async (_name, lost) => {
    const server = stubAnswers(lost, answered('ALREADY_APPLIED'));
    show();
    sendWith('stop');
    expect(await notice()).toContain('answer lost');
    fireEvent.click(screen.getByRole('button', { name: 'repeat' }));
    await waitFor(async () => expect(await notice()).toMatch(/^cancelledcharge_card/));
    const [first, second] = server.bodies();
    expect(first).toMatchObject({ reason: 'stop', command_id: expect.stringMatching(/^.{14}7/) });
    expect(second).toEqual(first);
  });
});
