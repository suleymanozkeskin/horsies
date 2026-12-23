import type { ReactNode } from 'react';

import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group';

/** Some choices, one of them chosen: the drawings of a run, for example. */
export function ViewSwitch<V extends string>({ label = 'Drawing', views, view, onView }: { label?: string; views: readonly V[]; view: V; onView: (view: V) => void }): ReactNode {
  return (
    <ToggleGroup
      type="single"
      value={view}
      // A click on the chosen item gives an empty value: it stays chosen.
      onValueChange={next => views.filter(each => each === next).forEach(onView)}
      variant="segment"
      size="segment"
      className="segment-track gap-0.5 rounded-full p-0.75"
      aria-label={label}
    >
      {views.map(each => (
        <ToggleGroupItem key={each} value={each} className="w-auto px-3">
          {each}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  );
}
