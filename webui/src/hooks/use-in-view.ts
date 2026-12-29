import { useEffect, useRef, useState, type RefObject } from 'react';

/** Whether the element of `ref` has been on the screen. It stays true, so what
 * a row has read once stays there. A browser with no observer shows each one. */
export function useInView<T extends Element>(): { ref: RefObject<T | null>; wasSeen: boolean } {
  const ref = useRef<T>(null);
  const [wasSeen, setWasSeen] = useState(() => typeof IntersectionObserver === 'undefined');
  useEffect(() => {
    if (wasSeen || ref.current === null) {
      return undefined;
    }
    const observer = new IntersectionObserver(entries => {
      if (entries.some(entry => entry.isIntersecting)) {
        setWasSeen(true);
      }
    });
    observer.observe(ref.current);
    return () => observer.disconnect();
  }, [wasSeen]);
  return { ref, wasSeen };
}
