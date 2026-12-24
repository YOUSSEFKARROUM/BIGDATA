import { Pause, Play } from "lucide-react";
import { formatDate } from "@/lib/signals";
import { type Replay, useReplayTime } from "@/lib/use-replay";

export function TrackPlayer({ replay, loading }: { replay: Replay; loading: boolean }) {
  const { bounds, playing, toggle, seek } = replay;
  const time = useReplayTime(replay.time);
  if (!bounds) {
    return <p className="flex min-h-11 items-center text-sm text-ink-soft">{loading ? "Lecture du trajet…" : "Aucun trajet enregistré sur cette période."}</p>;
  }
  const Icon = playing ? Pause : Play;
  return (
    <div className="flex items-center gap-3">
      <button type="button" onClick={toggle} aria-label={playing ? "Mettre le trajet en pause" : "Rejouer le trajet"}
        className="flex size-11 shrink-0 cursor-pointer items-center justify-center rounded-full bg-ink text-paper transition-transform duration-100 active:scale-95">
        <Icon className="size-4" fill="currentColor" aria-hidden="true" />
      </button>
      <label className="min-w-0 flex-1">
        <span className="flex justify-between gap-2 text-sm">
          <span>Trajet</span>
          <span className="text-ink-soft">{formatDate(new Date(time).toISOString())}</span>
        </span>
        <input type="range" min={bounds[0]} max={bounds[1]} step={1000} value={time} onChange={(e) => seek(Number(e.target.value))}
          aria-valuetext={formatDate(new Date(time).toISOString())} className="mt-1 block h-6 w-full cursor-pointer accent-caution" />
      </label>
    </div>
  );
}
