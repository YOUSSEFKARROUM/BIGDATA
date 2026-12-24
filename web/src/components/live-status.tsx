import { formatDate, formatDuration } from "@/lib/signals";
import type { VesselsMeta } from "@/lib/traffic";

const LATE_S = 180;

export function delayText(seconds: number): string {
  return seconds < 90 ? `${seconds}\u00a0s` : formatDuration(Math.round(seconds / 60));
}

export function LiveStatus({ meta, error }: { meta: VesselsMeta | null; error: string | null }) {
  if (error) return <p role="alert" className="border-l-2 border-caution pl-3 text-sm">{error} Nouvel essai automatique.</p>;
  if (!meta) return <p className="text-sm text-ink-soft">Connexion au trafic…</p>;
  if (meta.delay_s === null || meta.last_position_at === null) return <p className="text-sm">Aucune position reçue pour l'instant.</p>;
  const late = meta.delay_s > LATE_S;
  return (
    <p className="text-sm text-pretty">
      <strong className="font-medium">{meta.total.toLocaleString("fr-FR")} navires suivis</strong>
      {late
        ? <span className="text-late">. Collecte en retard : dernière position le {formatDate(meta.last_position_at)}.</span>
        : <span className="text-ink-soft">, {meta.positions_last_hour.toLocaleString("fr-FR")} positions en une heure. Retard du direct : {delayText(meta.delay_s)}.</span>}
    </p>
  );
}
