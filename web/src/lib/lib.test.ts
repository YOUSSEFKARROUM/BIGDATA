import { expect, test } from "vitest";
import { formatDegrees } from "@/components/map/chart-frame";
import { latestByShip } from "@/components/map/signal-markers";
import { delayText } from "@/components/live-status";
import { explain } from "./explain";
import { placeLabels } from "./labels";
import type { Signal } from "./signals";
import { circleRing, trackBounds, trackPeriod, trackUntil } from "./traffic";

const signal = (over: Partial<Signal>): Signal => ({
  id: "x", type: "coupure", verdict: "suspecte", ships: ["TEST"], mmsi: [1], started_at: "2026-12-22T12:00:00Z", ended_at: null,
  ongoing: true, lat: 60, lon: 26, facts: {}, ...over,
});

test("explain : valeur mesurée et seuil côte à côte, sans ligne vide", () => {
  const { criteria, lead } = explain(signal({ facts: { minutes: 40, neighbors_heard: 10, start_sog: 11.2, port: "Bronka", dist_port_nm: 13.3 } }));
  expect(criteria.map((c) => c.label)).toEqual(["Silence", "Voisins entendus", "Port le plus proche"]);
  expect(lead).toContain("à 13,3\u00a0milles de Bronka");
});

test("explain : chaque type de signal a son explication banale", () => {
  const all = [signal({}), signal({ type: "rencontre" }), signal({ type: "position", verdict: "trajectoire_anormale" }), signal({ type: "position", verdict: "positions_incoherentes" })];
  const texts = all.map((s) => explain(s));
  expect(new Set(texts.map((t) => t.title)).size).toBe(4);
  expect(texts.every((t) => t.otherwise.length > 20)).toBe(true);
});

test("trajet : période bornée, points jusqu'à l'instant choisi", () => {
  const now = Date.parse("2026-12-22T13:00:00Z");
  expect(trackPeriod({ started_at: "2026-12-22T12:00:00Z", ended_at: null }, now)).toEqual({ start: "2026-12-22T10:30:00.000Z", end: "2026-12-22T13:00:00.000Z" });
  const long = trackPeriod({ started_at: "2026-12-20T12:00:00Z", ended_at: null }, now);
  expect(Date.parse(long.end) - Date.parse(long.start)).toBe(24 * 3_600_000);
  const track = { mmsi: 1, points: [10, 20, 30].map((m) => ({ ts: `2026-12-22T12:${m}:00Z`, lat: 60, lon: 25 })) };
  expect(trackUntil(track, Date.parse("2026-12-22T12:20:00Z"))).toHaveLength(2);
  expect(trackBounds([track])).toEqual([Date.parse("2026-12-22T12:10:00Z"), Date.parse("2026-12-22T12:30:00Z")]);
  expect(trackBounds([{ mmsi: 1, points: [] }])).toBeNull();
});

test("noms sur la carte : jamais superposés, omis s'il n'y a pas de place", () => {
  expect(placeLabels([{ id: "a", x: 100, y: 100, width: 80 }, { id: "b", x: 400, y: 100, width: 80 }])).toEqual(new Map([["a", "bottom"], ["b", "bottom"]]));
  const near = placeLabels([{ id: "a", x: 100, y: 100, width: 120 }, { id: "b", x: 170, y: 100, width: 120 }]);
  expect(near.get("a")).toBe("bottom");
  expect(near.get("b")).toBe("top");
  expect(placeLabels([{ id: "a", x: 100, y: 100, width: 80 }], [{ x: 60, y: 118, w: 80, h: 20 }]).get("a")).toBe("top");
  expect(placeLabels(Array.from({ length: 8 }, (_, i) => ({ id: String(i), x: 100 + i, y: 100, width: 90 }))).size).toBeLessThan(8);
});

test("un seul cercle par navire, le plus récent", () => {
  expect(latestByShip([signal({ id: "1" }), signal({ id: "2" }), signal({ id: "3", mmsi: [1, 2] })]).map((s) => s.id)).toEqual(["1", "3"]);
});

test("degrés du cadre et retard lisible", () => {
  expect(formatDegrees(25 * 60 + 5, "E")).toBe("25°05′E");
  expect(formatDegrees(60 * 60, "N")).toBe("60°N");
  expect([delayText(24), delayText(600)]).toEqual(["24\u00a0s", "10\u00a0min"]);
});

test("cercle de fausses positions : titre, mesure et contour fermé", () => {
  const circle = { lat: 60.476, lon: 27.955, radius_nm: 2.92, share: 0.54, mean_error_m: 19 };
  const { title, criteria } = explain(signal({ type: "position", verdict: "positions_incoherentes", facts: { events: 26 } }), circle);
  expect(title).toBe("Fausses positions en cercle");
  expect(criteria[0]).toEqual({ label: "Rayon du cercle", value: "5,4\u00a0km", note: "Écart moyen 19\u00a0m" });
  const ring = circleRing(circle);
  expect(ring[0][0]).toBeCloseTo(ring.at(-1)![0], 6);
  expect(Math.max(...ring.map((p) => p[1])) - 60.476).toBeCloseTo(2.92 / 60, 4);
});
