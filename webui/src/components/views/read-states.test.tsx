import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';

import { NoRows, ReadPart, type ReadQuery } from '@/components/views/read-states';
import { ApiError } from '@/lib/http';

const down = new ApiError({ status: 503, code: 'DATABASE_UNAVAILABLE', detail: 'down' });

function show(query: Partial<ReadQuery<string>>): ReturnType<typeof vi.fn> {
  const refetch = vi.fn();
  render(<ReadPart query={{ data: undefined, error: null, dataUpdatedAt: 0, refetch, ...query }}>{text => <p>{text}</p>}</ReadPart>);
  return refetch;
}

describe('the part of a read', () => {
  it('has the shape of the rows before the first answer', () => {
    show({});
    expect(screen.getByRole('status', { name: 'loading' })).toBeTruthy();
  });

  it('says why the first read failed, and reads again', () => {
    const refetch = show({ error: down });
    expect(screen.getByRole('alert').textContent).toContain('not readDATABASE_UNAVAILABLE: down');
    fireEvent.click(screen.getByRole('button', { name: 'retry' }));
    expect(refetch).toHaveBeenCalledOnce();
  });

  it('draws the answer alone while the reads succeed', () => {
    show({ data: 'the rows', dataUpdatedAt: Date.now() });
    expect(screen.getByText('the rows')).toBeTruthy();
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('keeps the rows and says their age when a later read failed', () => {
    const refetch = show({ data: 'the rows', error: down, dataUpdatedAt: Date.now() - 45_000 });
    expect(screen.getByText('the rows')).toBeTruthy();
    expect(screen.getByRole('alert').textContent).toMatch(/^45(\.\d+)?s old/);
    fireEvent.click(screen.getByRole('button', { name: 'retry' }));
    expect(refetch).toHaveBeenCalledOnce();
  });
});

describe('an answer with no rows', () => {
  it('is one noun', () => {
    const { container } = render(<NoRows noun="no run" filter={null} />);
    expect(container.textContent).toBe('no run');
  });

  it('has the way back from a filter', () => {
    const onClear = vi.fn();
    render(<NoRows noun="no run" filter={{ noRows: 'no failed run', onClear }} />);
    expect(screen.getByText('no failed run')).toBeTruthy();
    fireEvent.click(screen.getByRole('button', { name: 'clear' }));
    expect(onClear).toHaveBeenCalledOnce();
  });
});
