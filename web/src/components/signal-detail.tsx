import { X } from "lucide-react";
import { motion } from "motion/react";
import { useEffect, useRef } from "react";
import { TrackPlayer } from "@/components/track-player";
import { explain } from "@/lib/explain";
import { formatDate, type Signal } from "@/lib/signals";
import type { FalseCircle } from "@/lib/traffic";
import type { Replay } from "@/lib/use-replay";
import { cn } from "@/lib/utils";

interface SignalDetailProps {
  signal: Signal;
  replay: Replay;
  circle: FalseCircle | null;
  loadingTrack: boolean;
  onClose: () => void;
  className?: string;
}

export function SignalDetail({ signal, circle, replay, loadingTrack, onClose, className }: SignalDetailProps) {
  const { title, lead, criteria, otherwise } = explain(signal, circle);
  const heading = useRef<HTMLHeadingElement>(null);
  useEffect(() => heading.current?.focus({ preventScroll: true }), [signal.id]);

  return (
    <motion.article
      aria-labelledby="detail-title"
      onKeyDown={(event) => event.key === "Escape" && onClose()}
      initial={{ opacity: 0, x: 24 }}
      animate={{ opacity: 1, x: 0 }}
      exit={{ opacity: 0, x: 24 }}
      transition={{ type: "spring", bounce: 0, duration: 0.35 }}
      className={cn("overflow-y-auto rounded-lg border border-rule bg-paper", className)}
    >
      <header className="flex items-start gap-2 pt-4 pr-2 pl-5">
        <div className="min-w-0 flex-1 pt-1">
          <p className="text-sm font-medium text-caution">{title}</p>
          <h2 ref={heading} id="detail-title" tabIndex={-1} className="mt-0.5 font-chart text-2xl leading-tight font-semibold tracking-[-0.015em] text-balance break-words outline-none">
            {signal.ships.join(" et ")}
          </h2>
        </div>
        <button type="button" onClick={onClose} aria-label="Fermer l'explication"
          className="flex size-11 shrink-0 cursor-pointer items-center justify-center rounded-full text-ink-soft transition-colors duration-100 hover:text-ink active:bg-water">
          <X className="size-5" aria-hidden="true" />
        </button>
      </header>
      <div className="space-y-5 px-5 pt-3 pb-5">
        <p className="leading-relaxed text-pretty">{lead}</p>
        <TrackPlayer replay={replay} loading={loadingTrack} />
        <section>
          <h3 className="font-chart text-lg font-semibold">Ce qui a été mesuré</h3>
          <dl className="mt-1 divide-y divide-rule">
            {criteria.map(({ label, value, note }) => (
              <div key={label} className="grid grid-cols-[1fr_auto] items-baseline gap-x-3 py-2">
                <dt>{label}</dt>
                <dd className="font-medium">{value}</dd>
                <dd className="col-span-2 text-sm text-ink-soft">{note}</dd>
              </div>
            ))}
          </dl>
        </section>
        <section>
          <h3 className="font-chart text-lg font-semibold">À garder en tête</h3>
          <p className="mt-1 leading-relaxed text-pretty">{otherwise}</p>
        </section>
        <p className="text-sm text-ink-soft">
          Du {formatDate(signal.started_at)} {signal.ongoing || !signal.ended_at ? "à maintenant" : `au ${formatDate(signal.ended_at)}`}.
        </p>
      </div>
    </motion.article>
  );
}
