import { formatDuration, type Signal } from "./signals";
import type { FalseCircle } from "./traffic";

export interface Criterion {
  label: string;
  value: string;
  /** Règle appliquée, ou précision sur la mesure. */
  note: string;
}

export interface Explanation {
  title: string;
  lead: string;
  criteria: Criterion[];
  otherwise: string;
}

const number = (value: number) => value.toLocaleString("fr-FR");
const known = (criteria: (Criterion | null)[]) => criteria.filter((c): c is Criterion => c !== null);
const when = <T,>(value: T | null | undefined, build: (v: T) => Criterion) => (value == null ? null : build(value));

function explainGap({ facts }: Signal): Explanation {
  const speed = facts.start_sog == null ? "avançait" : `avançait à ${number(facts.start_sog)}\u00a0nœuds`;
  const place = facts.port && facts.dist_port_nm != null ? `, à ${number(facts.dist_port_nm)}\u00a0milles de ${facts.port},` : "";
  return {
    title: "Balise coupée en route",
    lead: `Le navire ${speed}${place} quand sa balise s'est tue. Les navires autour de lui, eux, étaient toujours entendus.`,
    criteria: known([
      when(facts.minutes, (v) => ({ label: facts.listening_interrupted ? "Silence écouté" : "Silence", value: formatDuration(v), note: "Seuil : 15\u00a0min ou plus" })),
      when(facts.neighbors_heard, (v) => ({ label: "Voisins entendus", value: number(v), note: "Seuil : 1 ou plus à 20\u00a0milles" })),
      when(facts.coverage_pct, (v) => ({ label: "Réception autour", value: `${v}\u00a0%`, note: "Seuil : 50\u00a0% ou plus" })),
      when(facts.dist_port_nm, (v) => ({ label: "Port le plus proche", value: `${number(v)}\u00a0milles`, note: "Seuil : plus de 2\u00a0milles" })),
    ]),
    otherwise: "Une panne d'émetteur, une antenne masquée ou un trou de réception que notre mesure n'a pas vu.",
  };
}

function explainEncounter({ ships, facts }: Signal): Explanation {
  return {
    title: "Deux navires bord à bord au large",
    lead: `${ships.join(" et ")} sont restés côte à côte, presque immobiles, loin de tout port de notre liste.${facts.dark_involved ? " L'un des deux a coupé sa balise autour de la rencontre." : ""}`,
    criteria: known([
      when(facts.distance_m, (v) => ({ label: "Distance minimale", value: `${number(v)}\u00a0m`, note: "Seuil : 300\u00a0m ou moins" })),
      when(facts.minutes, (v) => ({ label: "Durée", value: formatDuration(v), note: "Seuil : 30\u00a0min ou plus" })),
      when(facts.max_sog, (v) => ({ label: "Vitesse maximale", value: `${number(v)}\u00a0nœud${v >= 2 ? "s" : ""}`, note: "Seuil : 3\u00a0nœuds ou moins" })),
      when(facts.dist_port_nm, (v) => ({ label: "Port le plus proche", value: `${number(v)}\u00a0milles`, note: "Seuil : plus de 3\u00a0milles" })),
    ]),
    otherwise: "Un transfert en mer déclaré et légal : ravitaillement, allègement de cargaison ou assistance.",
  };
}

function explainTrajectory({ facts }: Signal): Explanation {
  return {
    title: "Trajectoire inhabituelle",
    lead: `Le modèle d'apprentissage a trouvé cette route différente du trafic ordinaire.${facts.reason ? ` Motif principal\u00a0: ${facts.reason}.` : ""}`,
    criteria: known([
      when(facts.events, (v) => ({ label: "Fenêtres anormales", value: number(v), note: "Seuil : 2 ou plus, de 30\u00a0min" })),
      when(facts.score, (v) => ({ label: "Score d'anomalie", value: number(v), note: facts.threshold == null ? "Au-dessus du seuil" : `Seuil : ${number(facts.threshold)}` })),
    ]),
    otherwise: "Une attente avant l'entrée au port, un pilotage, des essais ou des travaux en mer.",
  };
}

const KM_PER_NM = 1.852;

const JUMP_TITLES: Record<string, string> = {
  mmsi_partage: "Deux émetteurs, un seul identifiant",
  brouillage_gps_probable: "Brouillage GPS probable",
  saut_position: "Saut de position impossible",
};

function explainJump({ verdict, facts }: Signal, circle: FalseCircle | null): Explanation {
  return {
    title: circle ? "Fausses positions en cercle" : JUMP_TITLES[verdict] ?? "Positions impossibles",
    lead: circle
      ? "Les positions diffusées sautent sur un cercle presque parfait. C'est la forme décrite pour le leurrage GPS : un faux signal que le récepteur du navire prend pour le vrai."
      : "La position diffusée saute d'un endroit à l'autre plus vite qu'aucun navire ne peut avancer.",
    criteria: known([
      when(circle, ({ radius_nm, mean_error_m }) => ({ label: "Rayon du cercle", value: `${number(Math.round(radius_nm * KM_PER_NM * 10) / 10)}\u00a0km`, note: `Écart moyen ${mean_error_m}\u00a0m` })),
      when(circle, ({ share }) => ({ label: "Positions sur le cercle", value: `${Math.round(share * 100)}\u00a0%`, note: "Seuil : 45\u00a0% ou plus" })),
      when(facts.events, (v) => ({ label: "Sauts observés", value: number(v), note: "Seuil : 1 ou plus" })),
      when(facts.max_distance_nm, (v) => ({ label: "Plus grand saut", value: `${number(v)}\u00a0mille${v >= 2 ? "s" : ""}`, note: "Seuil : 1\u00a0mille ou plus" })),
      when(facts.max_speed_kn, (v) => ({ label: "Vitesse qu'il faudrait", value: `${number(v)}\u00a0nœuds`, note: "Seuil : plus de 60\u00a0nœuds" })),
    ]),
    otherwise: circle
      ? "Le navire subit probablement le faux signal, il ne le crée pas. Nos données ne disent pas d'où il vient."
      : "Un récepteur GPS brouillé ou défaillant, sans aucune intention de l'équipage.",
  };
}

/** Pourquoi le système signale ce navire, et ce que cela peut aussi vouloir dire. */
export function explain(signal: Signal, circle: FalseCircle | null = null): Explanation {
  if (signal.type === "coupure") return explainGap(signal);
  if (signal.type === "rencontre") return explainEncounter(signal);
  return signal.verdict === "trajectoire_anormale" ? explainTrajectory(signal) : explainJump(signal, circle);
}
