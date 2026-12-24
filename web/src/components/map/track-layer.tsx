import type { FeatureCollection } from "geojson";
import type { GeoJSONSource } from "maplibre-gl";
import type { MotionValue } from "motion/react";
import { useEffect } from "react";
import { MapMarker, useMap } from "@/components/ui/map";
import { circleRing, type Track, trackUntil } from "@/lib/traffic";
import { useReplayTime } from "@/lib/use-replay";
import { COLORS } from "./style";

const lines = (tracks: Track[], time: number): FeatureCollection => ({
  type: "FeatureCollection",
  features: tracks.map((t) => ({
    type: "Feature", properties: {},
    geometry: { type: "LineString", coordinates: trackUntil(t, time).map((p) => [p.lon, p.lat]) },
  })),
});

const circles = (tracks: Track[]): FeatureCollection => ({
  type: "FeatureCollection",
  features: tracks.flatMap(({ circle }) => (circle ? [{ type: "Feature" as const, properties: {}, geometry: { type: "Polygon" as const, coordinates: [circleRing(circle)] } }] : [])),
});

/** Trajet des navires du signal ouvert, dessiné jusqu'à l'instant choisi. */
export function TrackLayer({ tracks, names, time: replayTime }: { tracks: Track[]; names: string[]; time: MotionValue<number> }) {
  const map = useMap();
  const time = useReplayTime(replayTime);

  useEffect(() => {
    map.addSource("tracks", { type: "geojson", data: lines([], 0) });
    const before = map.getLayer("vessels") ? "vessels" : undefined;
    map.addSource("circle", { type: "geojson", data: circles([]) });
    map.addLayer({ id: "circle-fill", type: "fill", source: "circle", paint: { "fill-color": COLORS.caution, "fill-opacity": 0.09 } }, before);
    map.addLayer({ id: "circle", type: "line", source: "circle", paint: { "line-color": COLORS.caution, "line-width": 5, "line-opacity": 0.3 } }, before);
    map.addLayer({ id: "tracks-halo", type: "line", source: "tracks", layout: { "line-join": "round", "line-cap": "round" },
      paint: { "line-color": COLORS.paper, "line-width": 5, "line-opacity": 0.85 } }, before);
    map.addLayer({ id: "tracks", type: "line", source: "tracks", layout: { "line-join": "round", "line-cap": "round" },
      paint: { "line-color": COLORS.caution, "line-width": 2 } }, before);
    return () => {
      if (!map.style) return;
      map.removeLayer("tracks");
      map.removeLayer("tracks-halo");
      map.removeSource("tracks");
      map.removeLayer("circle");
      map.removeLayer("circle-fill");
      map.removeSource("circle");
    };
  }, [map]);

  useEffect(() => void map.getSource<GeoJSONSource>("tracks")?.setData(lines(tracks, time)), [map, tracks, time]);

  useEffect(() => void map.getSource<GeoJSONSource>("circle")?.setData(circles(tracks)), [map, tracks]);

  return tracks.map((track, index) => {
    const last = trackUntil(track, time).at(-1);
    if (!last) return null;
    return (
      <MapMarker key={track.mmsi} longitude={last.lon} latitude={last.lat} zIndex={5}>
        <span className="pointer-events-none relative block size-3 rounded-full border-2 border-paper bg-caution">
          {tracks.length > 1 && (
            <span className={`absolute left-1/2 -translate-x-1/2 rounded-sm bg-caution px-1.5 py-0.5 text-xs font-medium whitespace-nowrap text-paper ${index ? "top-4" : "bottom-4"}`}>
              {names[index]}
            </span>
          )}
        </span>
      </MapMarker>
    );
  });
}
