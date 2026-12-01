// "Now spinning" — who among the four is actually streaming right now.
//
// The server defines "active" as having pinged /api/listens in the last five
// minutes. Beta never recorded listens, so nobody on the beta UI could ever
// appear here (or count toward anyone else's view) until the listen recorder
// landed — this chip is the visible half of that fix.
//
// Polls on a 30s cadence; the server caches the answer for ~20s, so going
// faster buys nothing.
import React, { useEffect, useState } from 'react';
import { RadioIcon } from 'lucide-react';

const POLL_MS = 30_000;

interface SpinRow {
  show_date: string;
  count: number;
}
interface NowSpinning {
  active: number;
  rows: SpinRow[];
}

interface Props {
  /** Jump to a show someone else is playing. */
  onOpenShow?: (date: string) => void;
}

export function NowSpinning({ onOpenShow }: Props) {
  const [data, setData] = useState<NowSpinning | null>(null);
  const [open, setOpen] = useState(false);

  useEffect(() => {
    let alive = true;
    let timer = 0;
    const poll = async () => {
      try {
        const res = await fetch('/api/community/now-spinning', { credentials: 'include' });
        if (res.ok && alive) {
          const json = await res.json();
          setData({
            active: Number(json?.active ?? 0),
            rows: Array.isArray(json?.rows) ? json.rows : [],
          });
        }
      } catch {
        /* transient — next poll retries */
      }
      if (alive) timer = window.setTimeout(poll, POLL_MS);
    };
    poll();
    return () => {
      alive = false;
      window.clearTimeout(timer);
    };
  }, []);

  // Nothing to say when the room is empty — don't take up header space.
  if (!data || data.active <= 0) return null;

  return (
    <div className="relative">
      <button
        type="button"
        onClick={() => setOpen((o) => !o)}
        aria-expanded={open}
        aria-label={`${data.active} listening now`}
        title={`${data.active} listening now`}
        className="flex items-center gap-1.5 rounded-sm border border-line px-2 py-1 text-[10px] font-mono uppercase tracking-wide text-muted transition-colors duration-150 ease-archive hover:border-royal-light/60 hover:text-ink"
      >
        <RadioIcon className="h-3 w-3 text-royal-bright" />
        <span className="text-royal-bright">{data.active}</span>
        <span className="hidden sm:inline">spinning</span>
      </button>

      {open && data.rows.length > 0 && (
        <div className="absolute right-0 top-full z-[600] mt-1 w-56 rounded-sm border border-line bg-surface p-2 shadow-lg">
          <p className="mb-1 px-1 text-[9px] uppercase tracking-[0.14em] text-muted">
            Playing right now
          </p>
          <ul>
            {data.rows.map((r) => (
              <li key={r.show_date}>
                <button
                  type="button"
                  onClick={() => {
                    setOpen(false);
                    onOpenShow?.(r.show_date);
                  }}
                  className="flex w-full items-center justify-between gap-2 rounded-sm px-1 py-1 text-left font-mono text-[11px] tabular-nums text-ink transition-colors duration-100 hover:bg-surface2"
                >
                  <span>{r.show_date}</span>
                  {r.count > 1 && <span className="text-muted">×{r.count}</span>}
                </button>
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}
