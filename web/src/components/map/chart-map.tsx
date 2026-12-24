import { Minus, Plus, Scan } from "lucide-react";
import type { MotionValue } from "motion/react";
import { type ReactNode, useEffect } from "react";
import { Map, useMap } from "@/components/ui/map";
import type { Signal } from "@/lib/signals";
import type { Track, Vessel } from "@/lib/traffic";
import { ChartFrame } from "./chart-frame";
import { PlaceNames } from "./place-names";
import { SignalMarkers } from "./signal-markers";
import { BOUNDS, chartStyle } from "./style";
import { TrackLayer } from "./track-layer";
import { VesselLayer } from "./vessel-layer";

const DETAIL_PX = 392;                              // largeur du panneau d'explication posé sur la carte
const SIDE_PANEL = "(min-width: 1024px)";          // en dessous, le panneau est sous la carte
const FOCUS_ZOOM = 9.4;

const focusPadding = () => ({ top: 48, bottom: 48, left: 48, right: window.matchMedia(SIDE_PANEL).matches ? DETAIL_PX + 48 : 48 });

/** Centre la carte sur le signal ouvert, trajet compris ; revient à la vue d'ensemble quand on le ferme. */
function Camera({ selected, tracks }: { selected: Signal | null; tracks: Track[] | null }) {
  const map = useMap();
  const id = selected?.id;
  useEffect(() => {
    if (!selected) {
      map.fitBounds(BOUNDS, { padding: 12, duration: 900 });
      return;
    }
    if (!tracks) return;
    const points = [...tracks.flatMap((t) => t.points), selected];
    const [lons, lats] = [points.map((p) => p.lon), points.map((p) => p.lat)];
    map.fitBounds([[Math.min(...lons), Math.min(...lats)], [Math.max(...lons), Math.max(...lats)]],
      { padding: focusPadding(), maxZoom: FOCUS_ZOOM, duration: 1100 });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [map, id, tracks]);
  return null;
}

function ControlButton({ label, onClick, children }: { label: string; onClick: () => void; children: ReactNode }) {
  return (
    <button type="button" aria-label={label} title={label} onClick={onClick}
      className="flex size-11 cursor-pointer items-center justify-center text-ink transition-colors duration-100 hover:bg-water/50 active:bg-water focus-visible:-outline-offset-2">
      {children}
    </button>
  );
}

function Controls() {
  const map = useMap();
  return (
    <div className="absolute top-4 left-4 z-20 divide-y divide-rule overflow-hidden rounded-md border border-rule bg-paper">
      <ControlButton label="Zoomer" onClick={() => map.zoomIn()}><Plus className="size-4" aria-hidden="true" /></ControlButton>
      <ControlButton label="Dézoomer" onClick={() => map.zoomOut()}><Minus className="size-4" aria-hidden="true" /></ControlButton>
      <ControlButton label="Voir tout le golfe" onClick={() => map.fitBounds(BOUNDS, { padding: 12 })}><Scan className="size-4" aria-hidden="true" /></ControlButton>
    </div>
  );
}

function Legend() {
  return (
    <ul className="absolute bottom-4 left-4 z-20 flex flex-wrap gap-x-4 gap-y-1 rounded-md border border-rule bg-paper px-3 py-2 text-xs">
      <li className="flex items-center gap-1.5"><svg viewBox="0 0 16 16" className="size-3.5" aria-hidden="true"><path d="M8 1 12 14 8 11.5 4 14Z" fill="var(--color-vessel)" /></svg>En route</li>
      <li className="flex items-center gap-1.5"><svg viewBox="0 0 16 16" className="size-3.5" aria-hidden="true"><circle cx="8" cy="8" r="3.5" fill="var(--color-vessel)" /></svg>À l'arrêt</li>
      <li className="flex items-center gap-1.5"><svg viewBox="0 0 16 16" className="size-3.5" aria-hidden="true"><circle cx="8" cy="8" r="6.5" fill="none" stroke="var(--color-caution)" strokeWidth="1.5" strokeDasharray="3 2.1" /></svg>Signalé</li>
    </ul>
  );
}

interface ChartMapProps {
  vessels: Vessel[];
  signals: Signal[];
  selected: Signal | null;
  tracks: Track[] | null;
  time: MotionValue<number>;
  onSelect: (signal: Signal) => void;
}

export default function ChartMap({ vessels, signals, selected, tracks, time, onSelect }: ChartMapProps) {
  return (
    <Map label="Carte du golfe de Finlande : navires en direct et signaux" style={chartStyle} bounds={BOUNDS} fitBoundsOptions={{ padding: 12 }} minZoom={4.6} maxZoom={14}
      maxBounds={[[18.6, 57.05], [34.4, 62.75]]} className="bg-water">
      <PlaceNames />
      <VesselLayer vessels={vessels} />
      {selected && tracks && <TrackLayer key={selected.id} tracks={tracks} names={selected.ships} time={time} />}
      <SignalMarkers signals={signals} selected={selected} onSelect={onSelect} />
      <Camera selected={selected} tracks={tracks} />
      <ChartFrame />
      <Controls />
      <Legend />
    </Map>
  );
}
