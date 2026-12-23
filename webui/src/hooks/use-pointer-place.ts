import { useState, type PointerEvent } from 'react';

/** The place of the pointer over a chart, 0 to 100; `null` while it is not there. */
export function usePointerPlace(): { x: number | null; follow: (event: PointerEvent<HTMLElement>) => void; leave: () => void } {
  const [x, setX] = useState<number | null>(null);
  const follow = (event: PointerEvent<HTMLElement>): void => {
    const box = event.currentTarget.getBoundingClientRect();
    setX(box.width === 0 ? null : ((event.clientX - box.left) / box.width) * 100);
  };
  return { x, follow, leave: () => setX(null) };
}
