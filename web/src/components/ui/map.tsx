// Structure : 21st.dev, @mapcn/mapcn-marker-tooltip (carte et repères MapLibre), réduite aux besoins du projet.
import { type MapOptions, Map as MapLibreMap, Marker, type MarkerOptions, setWorkerUrl } from "maplibre-gl";
import workerUrl from "maplibre-gl/dist/maplibre-gl-worker.mjs?worker&url";
import "maplibre-gl/dist/maplibre-gl.css";
import { createContext, type ReactNode, useContext, useEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { cn } from "@/lib/utils";

setWorkerUrl(workerUrl);

const MapContext = createContext<MapLibreMap | null>(null);

export function useMap(): MapLibreMap {
  const map = useContext(MapContext);
  if (!map) throw new Error("useMap doit être utilisé dans <Map>");
  return map;
}

type MapProps = { children?: ReactNode; className?: string; label: string } & Omit<MapOptions, "container">;

export function Map({ children, className, label, ...options }: MapProps) {
  const container = useRef<HTMLDivElement>(null);
  const [map, setMap] = useState<MapLibreMap | null>(null);

  useEffect(() => {
    if (!container.current) return;
    const created = new MapLibreMap({ container: container.current, attributionControl: false, dragRotate: false, pitchWithRotate: false, ...options });
    created.touchZoomRotate.disableRotation();
    created.getCanvas().setAttribute("aria-label", label);
    created.on("load", () => setMap(created));
    return () => {
      setMap(null);
      created.remove();
    };
    // La carte est créée une seule fois ; la suite passe par useMap().
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  return (
    <div className={cn("relative h-full w-full", className)}>
      <div ref={container} className="absolute! inset-0" />
      {map && <MapContext.Provider value={map}>{children}</MapContext.Provider>}
    </div>
  );
}

type MapMarkerProps = { longitude: number; latitude: number; zIndex?: number; children: ReactNode } & Omit<MarkerOptions, "element">;

export function MapMarker({ longitude, latitude, zIndex, children, ...options }: MapMarkerProps) {
  const map = useMap();
  const marker = useMemo(
    () => new Marker({ ...options, element: document.createElement("div") }).setLngLat([longitude, latitude]),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [],
  );

  useEffect(() => {
    marker.addTo(map);
    // MapLibre nomme chaque repère « Map marker » : le nom utile est celui du bouton qu'il contient.
    marker.getElement().removeAttribute("aria-label");
    marker.getElement().removeAttribute("role");
    marker.getElement().removeAttribute("tabindex");
    return () => void marker.remove();
  }, [map, marker]);
  useEffect(() => void marker.setLngLat([longitude, latitude]), [marker, longitude, latitude]);
  useEffect(() => void (marker.getElement().style.zIndex = String(zIndex ?? 0)), [marker, zIndex]);

  return createPortal(children, marker.getElement());
}
