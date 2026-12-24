import type { FeatureCollection } from "geojson";
import { type GeoJSONSource, type MapLayerMouseEvent, Popup } from "maplibre-gl";
import { useEffect } from "react";
import { useMap } from "@/components/ui/map";
import type { Vessel } from "@/lib/traffic";
import { COLORS } from "./style";

const MOVING_KN = 0.5;
const ICON = 32;

function drawIcon(moving: boolean): ImageData {
  const canvas = document.createElement("canvas");
  canvas.width = canvas.height = ICON;
  const context = canvas.getContext("2d");
  if (!context) throw new Error("Canvas 2D indisponible");
  context.fillStyle = COLORS.vessel;
  context.strokeStyle = COLORS.paper;
  context.lineWidth = 2;
  context.beginPath();
  if (moving) {
    context.moveTo(16, 3);
    context.lineTo(23.5, 28);
    context.lineTo(16, 23.5);
    context.lineTo(8.5, 28);
    context.closePath();
  } else {
    context.arc(16, 16, 5.5, 0, 2 * Math.PI);
  }
  context.stroke();
  context.fill();
  return context.getImageData(0, 0, ICON, ICON);
}

function toGeoJson(vessels: Vessel[]): FeatureCollection {
  return {
    type: "FeatureCollection",
    features: vessels.map((v) => ({
      type: "Feature",
      geometry: { type: "Point", coordinates: [v.lon, v.lat] },
      properties: { mmsi: v.mmsi, name: v.name ?? `MMSI ${v.mmsi}`, category: v.category, sog: v.sog ?? -1, course: v.course ?? 0,
        icon: (v.sog ?? 0) > MOVING_KN ? "moving" : "stopped" },
    })),
  };
}

function describe({ category, sog }: Record<string, unknown>): string {
  const speed = typeof sog === "number" && sog >= 0 ? (sog > MOVING_KN ? `${sog.toLocaleString("fr-FR", { maximumFractionDigits: 1 })}\u00a0nœuds` : "à l'arrêt") : null;
  return [category === "inconnu" ? null : String(category), speed].filter(Boolean).join(", ");
}

export function VesselLayer({ vessels }: { vessels: Vessel[] }) {
  const map = useMap();

  useEffect(() => {
    for (const [name, moving] of [["moving", true], ["stopped", false]] as const) {
      if (!map.hasImage(name)) map.addImage(name, drawIcon(moving), { pixelRatio: 2 });
    }
    map.addSource("vessels", { type: "geojson", data: toGeoJson([]) });
    map.addLayer({ id: "vessels", type: "symbol", source: "vessels", layout: {
      "icon-image": ["get", "icon"], "icon-rotate": ["get", "course"], "icon-rotation-alignment": "map", "icon-allow-overlap": true,
      "icon-size": ["interpolate", ["linear"], ["zoom"], 6, 0.75, 8, 1, 11, 1.4] } });

    const popup = new Popup({ closeButton: false, closeOnClick: false, offset: 12, className: "vessel-popup" });
    const show = (event: MapLayerMouseEvent) => {
      const feature = event.features?.[0];
      if (feature?.geometry.type !== "Point") return;
      const content = document.createElement("div");
      const name = content.appendChild(document.createElement("strong"));
      name.textContent = String(feature.properties.name);
      const details = describe(feature.properties);
      if (details) content.appendChild(document.createElement("span")).textContent = details;
      popup.setLngLat(feature.geometry.coordinates as [number, number]).setDOMContent(content).addTo(map);
      map.getCanvas().style.cursor = "pointer";
    };
    const hide = () => {
      popup.remove();
      map.getCanvas().style.cursor = "";
    };
    map.on("mousemove", "vessels", show);
    map.on("click", "vessels", show);                 // au doigt : toucher le navire
    map.on("mouseleave", "vessels", hide);
    return () => {
      popup.remove();
      map.off("mousemove", "vessels", show);
      map.off("click", "vessels", show);
      map.off("mouseleave", "vessels", hide);
      if (!map.style) return;                         // carte déjà détruite
      map.removeLayer("vessels");
      map.removeSource("vessels");
    };
  }, [map]);

  useEffect(() => void map.getSource<GeoJSONSource>("vessels")?.setData(toGeoJson(vessels)), [map, vessels]);
  return null;
}
