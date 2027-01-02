// Minimal toast surface. Actions need a notification channel that can carry a
// single affordance (Retry on a 503; a 500 has none), and nothing more — so this is a provider,
// a queue, and a fixed-position list rather than a dependency.

import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from 'react';

import { CircleCheck, CircleMinus, CircleX, Info, X, type LucideIcon } from 'lucide-react';

export type ToastTone = 'success' | 'error' | 'warning' | 'info';

export interface ToastAction {
  label: string;
  onSelect: () => void;
}

export interface ToastInput {
  tone: ToastTone;
  title: string;
  detail?: string;
  action?: ToastAction;
  /** Milliseconds before auto-dismiss. Omit for a sticky toast. */
  durationMs?: number;
}

interface Toast extends ToastInput {
  id: number;
}

interface ToastControls {
  notify: (input: ToastInput) => number;
  dismiss: (id: number) => void;
}

const ToastContext = createContext<ToastControls | null>(null);

export function useToast(): ToastControls {
  const controls = useContext(ToastContext);
  if (controls === null) {
    throw new Error('useToast must be used inside <ToastProvider>.');
  }
  return controls;
}

const TONE_COLOR: Record<ToastTone, string> = {
  success: 'var(--success)',
  error: 'var(--error)',
  warning: 'var(--warning-dark)',
  info: 'var(--info)',
};

const TONE_ICON: Record<ToastTone, LucideIcon> = {
  success: CircleCheck,
  error: CircleX,
  warning: CircleMinus,
  info: Info,
};

const DEFAULT_DURATION_MS = 6_000;

export function ToastProvider({ children }: { children: ReactNode }): ReactNode {
  const [toasts, setToasts] = useState<Toast[]>([]);
  const nextId = useRef(1);
  const mounted = useRef(true);
  /** The auto-dismiss timer of each shown toast that has one, by toast id. */
  const timers = useRef(new Map<number, number>());

  // A timer that outlives the provider would set the state of a component that is gone.
  useEffect(() => {
    const pending = timers.current;
    mounted.current = true;
    return () => {
      mounted.current = false;
      pending.forEach(timer => window.clearTimeout(timer));
      pending.clear();
    };
  }, []);

  const dismiss = useCallback((id: number): void => {
    window.clearTimeout(timers.current.get(id));
    timers.current.delete(id);
    setToasts(current => current.filter(toast => toast.id !== id));
  }, []);

  const notify = useCallback(
    (input: ToastInput): number => {
      const id = nextId.current++;
      // The answer of a command can arrive after the unmount: there is no place to show it.
      if (!mounted.current) return id;
      setToasts(current => [...current, { ...input, id }]);
      const duration = input.durationMs ?? DEFAULT_DURATION_MS;
      if (duration > 0) {
        timers.current.set(id, window.setTimeout(() => dismiss(id), duration));
      }
      return id;
    },
    [dismiss]
  );

  const controls = useMemo<ToastControls>(
    () => ({ notify, dismiss }),
    [notify, dismiss]
  );

  return (
    <ToastContext.Provider value={controls}>
      {children}
      <div
        className="pointer-events-none fixed bottom-4 right-4 z-100 flex w-full max-w-sm flex-col gap-2"
        role="region"
        aria-label="Notifications"
      >
        {toasts.map(toast => {
          const Icon = TONE_ICON[toast.tone];
          return (
          <div
            key={toast.id}
            role="status"
            className="glass-menu pointer-events-auto flex items-start gap-3 rounded-xl p-3 text-sm"
          >
            <Icon className="mt-0.5 size-4 shrink-0" style={{ color: TONE_COLOR[toast.tone] }} aria-hidden />
            <span className="flex min-w-0 flex-1 flex-col gap-0.5 break-words">
              <b className="font-semibold">{toast.title}</b>
              {toast.detail !== undefined && <span className="text-muted-foreground">{toast.detail}</span>}
            </span>
            {toast.action && (
              <button
                type="button"
                onClick={() => {
                  dismiss(toast.id);
                  toast.action?.onSelect();
                }}
                className="shrink-0 rounded border border-hairline-strong px-2 py-0.5 text-xs font-medium hover:bg-surface-hover"
              >
                {toast.action.label}
              </button>
            )}
            <button
              type="button"
              onClick={() => dismiss(toast.id)}
              aria-label="Dismiss notification"
              className="shrink-0 rounded p-0.5 text-muted-foreground hover:text-foreground"
            >
              <X className="size-3.5" />
            </button>
          </div>
          );
        })}
      </div>
    </ToastContext.Provider>
  );
}
