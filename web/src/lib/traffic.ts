import { useEffect, useState } from "react";
import type { Signal } from "./signals";
import { fetchEnvelope } from "./use-polling";

export interface Vessel {
  mmsi: number;
  name: string | null;
  category: string;
  flag: string | null;
  lat: number;
  lon: number;
  sog: number | null;
  course: number | null;
  nav_status: number | null;
  ts: string;
}

export interface VesselsMeta {
  total: number;
  positions_last_hour: number;
  last_position_at: string | null;
  delay_s: number | null;
}

export interface TrackPoint {
  ts: string;
  lat: number;
  lon: number;
}

/** Cercle dessiné par de fausses positions (mesuré par l'API). */
export interface FalseCircle {
  lat: number;
  lon: number;
  radius_nm: number;
  share: number;
  mean_error_m: number;
}

export interface Track {
  mmsi: number;
  points: TrackPoint[];
  circle?: FalseCircle | null;
}

const BEFORE_MS = 90 * 60_000;
const AFTER_MS = 30 * 60_000;
const LONGEST_MS = 24 * 3_600_000;

/** Période à dessiner : 1 h 30 avant le signal, 30 min après, 24 h au plus. */
export function trackPeriod(signal: Pick<Signal, "started_at" | "ended_at">, now = Date.now()): { start: string; end: string } {
  const end = Math.min(now, Date.parse(signal.ended_at ?? new Date(now).toISOString()) + AFTER_MS);
  const start = Math.max(Date.parse(signal.started_at) - BEFORE_MS, end - LONGEST_MS);
  return { start: new Date(start).toISOString(), end: new Date(end).toISOString() };
}

/** Portion de trajet déjà parcourue à l'instant t (0 = début, 1 = fin de la période affichée). */
export function trackUntil(track: Track, time: number): TrackPoint[] {
  return track.points.filter((p) => Date.parse(p.ts) <= time);
}

export function trackBounds(tracks: Track[]): [number, number] | null {
  const times = tracks.flatMap((t) => t.points.map((p) => Date.parse(p.ts)));
  return times.length > 1 ? [Math.min(...times), Math.max(...times)] : null;
}

/** Contour du cercle, en longitude et latitude. */
export function circleRing({ lat, lon, radius_nm }: FalseCircle, steps = 96): [number, number][] {
  const stretch = Math.cos((lat * Math.PI) / 180);
  return Array.from({ length: steps + 1 }, (_, i) => {
    const angle = (2 * Math.PI * i) / steps;
    return [lon + (radius_nm / 60 / stretch) * Math.cos(angle), lat + (radius_nm / 60) * Math.sin(angle)];
  });
}

/** Trajets des navires d'un signal. null pendant la lecture, [] si rien n'est disponible. */
export function useTracks(signal: Signal | null): Track[] | null {
  const [state, setState] = useState<{ id: string; tracks: Track[] } | null>(null);
  const id = signal?.id ?? null;

  useEffect(() => {
    if (!signal) return;
    const controller = new AbortController();
    const query = new URLSearchParams([...signal.mmsi.map((m) => ["mmsi", String(m)]), ...Object.entries(trackPeriod(signal))]);
    fetchEnvelope<Track[]>(`/api/tracks?${query}`, controller.signal)
      .then(({ data }) => setState({ id: signal.id, tracks: data }))
      .catch(() => {
        // Le trajet est un complément : l'explication reste lisible sans lui.
        if (!controller.signal.aborted) setState({ id: signal.id, tracks: [] });
      });
    return () => controller.abort();
    // Le signal est relu toutes les 15 s : son trajet n'est rechargé que si l'on en ouvre un autre.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [id]);

  return state && state.id === id ? state.tracks : null;
}
