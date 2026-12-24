export type SignalType = "coupure" | "rencontre" | "position";

export interface Signal {
  id: string;
  type: SignalType;
  verdict: string;
  ships: string[];
  mmsi: number[];
  started_at: string;
  ended_at: string | null;
  ongoing: boolean;
  lat: number;
  lon: number;
  facts: {
    minutes?: number | null;
    listening_interrupted?: boolean | null;
    neighbors_heard?: number | null;
    port?: string | null;
    dist_port_nm?: number | null;
    distance_m?: number | null;
    dark_involved?: boolean | null;
    events?: number | null;
    max_distance_nm?: number | null;
    max_speed_kn?: number | null;
    reason?: string | null;
    start_sog?: number | null;
    coverage_pct?: number | null;
    distance_nm?: number | null;
    category_a?: string | null;
    category_b?: string | null;
    max_sog?: number | null;
    category?: string | null;
    score?: number | null;
    threshold?: number | null;
  };
}

export interface SignalsResponse {
  success: boolean;
  data: Signal[] | null;
  error: string | null;
  meta: { total: number; hours: number; last_position_at: string | null } | null;
}

export function formatDuration(minutes: number): string {
  if (minutes < 60) return `${minutes} min`;
  const rest = minutes % 60;
  return rest ? `${Math.floor(minutes / 60)} h ${String(rest).padStart(2, "0")}` : `${minutes / 60} h`;
}

const DATE = new Intl.DateTimeFormat("fr-FR", { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });

export function formatDate(iso: string): string {
  return DATE.format(new Date(iso));
}

function describePosition({ verdict, facts }: Signal): string {
  const jump = facts.max_distance_nm == null ? "" : `, jusqu'à ${facts.max_distance_nm.toLocaleString("fr-FR")} ${facts.max_distance_nm < 2 ? "mille" : "milles"}`;
  switch (verdict) {
    case "mmsi_partage":
      return "Deux émetteurs semblent utiliser le même identifiant";
    case "brouillage_gps_probable":
      return "Position qui saute en même temps que d'autres navires";
    case "trajectoire_anormale":
      return facts.reason ? `Trajectoire inhabituelle : ${facts.reason}` : "Trajectoire inhabituelle";
    case "saut_position":
      return `Saut de position impossible${jump}`;
    default:
      return `${facts.events ?? 0} sauts de position impossibles${jump}`;
  }
}

/** Le fait observé, en une phrase. Jamais une accusation. */
export function describe(signal: Signal): string {
  const { type, facts, ongoing } = signal;
  const duration = facts.minutes == null ? null : formatDuration(facts.minutes);
  if (type === "coupure") {
    if (!duration) return "Balise muette";
    if (facts.listening_interrupted) return `Balise muette pendant nos ${duration} d'écoute`;
    return ongoing ? `Balise muette depuis ${duration}` : `Balise muette pendant ${duration}`;
  }
  if (type === "rencontre") {
    const near = facts.distance_m == null ? "Côte à côte" : `À ${facts.distance_m} m l'un de l'autre`;
    return `${near}${duration ? ` pendant ${duration}` : ""}${facts.dark_involved ? ", balise coupée" : ""}`;
  }
  return describePosition(signal);
}
