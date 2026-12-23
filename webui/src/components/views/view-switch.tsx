import type { ReactNode } from 'react';

import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';

/** The drawings of one run, one of them chosen. */
export function ViewSwitch<V extends string>({ views, view, onView }: { views: readonly V[]; view: V; onView: (view: V) => void }): ReactNode {
  return (
    <ToggleGroup
      type="single"
      value={view}
      // A click on the chosen item gives an empty value: it stays chosen.
      onValueChange={next => views.filter(each => each === next).forEach(onView)}
      variant="segment"
      size="segment"
      className="segment-track gap-0.5 rounded-full p-0.75"
      aria-label="Drawing"
    >
      {views.map(each => (
        <ToggleGroupItem key={each} value={each} className="w-auto px-3">
          {each}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}
