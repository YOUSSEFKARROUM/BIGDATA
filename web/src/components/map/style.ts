import type { StyleSpecification } from "maplibre-gl";

export const COLORS = {
  water: "#dceaf0", shoal: "#c3dce8", land: "#efe3c2", coast: "#8c7b4f", grid: "#a9c3cf",
  vessel: "#1f5f8b", caution: "#a3195b", paper: "#fcfbf7", ink: "#16303f",
} as const;

const line = (coordinates: number[][]) => ({ type: "Feature" as const, properties: {}, geometry: { type: "LineString" as const, coordinates } });

/** Méridiens tous les degrés, parallèles tous les demi-degrés, comme sur une carte générale. */
function graticule() {
  const meridians = Array.from({ length: 15 }, (_, i) => line([[20 + i, 57], [20 + i, 63]]));
  const parallels = Array.from({ length: 11 }, (_, i) => line([[18, 57.5 + i / 2], [35, 57.5 + i / 2]]));
  return { type: "FeatureCollection" as const, features: [...meridians, ...parallels] };
}

/** Fond entièrement local : aucune tuile, aucun appel à Internet. */
export const chartStyle: StyleSpecification = {
  version: 8,
  sources: {
    land: { type: "geojson", data: "/coast.json", attribution: "GSHHG" },
    grid: { type: "geojson", data: graticule() },
  },
  layers: [
    { id: "water", type: "background", paint: { "background-color": COLORS.water } },
    { id: "shoal", type: "line", source: "land", paint: {
      "line-color": COLORS.shoal, "line-blur": ["interpolate", ["linear"], ["zoom"], 6, 6, 9, 8],
      "line-width": ["interpolate", ["linear"], ["zoom"], 6, 10, 9, 14] } },
    { id: "grid", type: "line", source: "grid", paint: { "line-color": COLORS.grid, "line-width": 0.75 } },
    { id: "land", type: "fill", source: "land", paint: { "fill-color": COLORS.land } },
    { id: "coast", type: "line", source: "land", paint: {
      "line-color": COLORS.coast, "line-width": ["interpolate", ["linear"], ["zoom"], 6, 0.6, 11, 1.2] } },
  ],
};

export const BOUNDS: [[number, number], [number, number]] = [[22.5, 59.0], [30.3, 60.8]];
