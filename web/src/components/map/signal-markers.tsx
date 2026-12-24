import { motion } from "motion/react";
import { useEffect, useMemo, useState } from "react";
import { MapMarker, useMap } from "@/components/ui/map";
import { type Labelled, type Obstacle, placeLabels, type Side } from "@/lib/labels";
import type { Signal } from "@/lib/signals";
import { cn } from "@/lib/utils";
import { PORTS } from "./place-names";

const SIDE_CLASSES: Record<Side, string> = {
  bottom: "top-full left-1/2 -translate-x-1/2", top: "bottom-full left-1/2 -translate-x-1/2",
  right: "left-full top-1/2 ml-1 -translate-y-1/2", left: "right-full top-1/2 mr-1 -translate-y-1/2",
};
const CHARACTER_PX = 8.6;
const PORT_CHARACTER_PX = 6.6;
const PORT_HEIGHT = 22;

const nameOf = (signal: Signal) => signal.ships.join(" et ");

/** Un seul cercle par navire (ou paire) : le signal le plus récent. */
export function latestByShip(signals: Signal[]): Signal[] {
  const seen = new Set<string>();
  return signals.filter((s) => {
    const key = s.mmsi.join("-");
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

function portBoxes(project: (at: [number, number]) => { x: number; y: number }): Obstacle[] {
  return PORTS.map(({ name, lon, lat, anchor }) => {
    const { x, y } = project([lon, lat]);
    const w = name.length * PORT_CHARACTER_PX + 8;
    const left = anchor === "left" ? x : anchor === "right" ? x - w : x - w / 2;
    const top = anchor === "top" ? y : anchor === "bottom" ? y - PORT_HEIGHT : y - PORT_HEIGHT / 2;
    return { x: left, y: top, w, h: PORT_HEIGHT };
  });
}

function useLabelSides(signals: Signal[]): Map<string, Side> {
  const map = useMap();
  const [sides, setSides] = useState<Map<string, Side>>(new Map());
  useEffect(() => {
    const place = () => {
      const points: Labelled[] = signals.map((s) => {
        const { x, y } = map.project([s.lon, s.lat]);
        return { id: s.id, x, y, width: nameOf(s).length * CHARACTER_PX };
      });
      setSides(placeLabels(points, portBoxes((at) => map.project(at))));
    };
    place();
    map.on("moveend", place);
    map.on("resize", place);
    return () => {
      map.off("moveend", place);
      map.off("resize", place);
    };
  }, [map, signals]);
  return sides;
}

interface SignalMarkersProps {
  signals: Signal[];
  selected: Signal | null;
  onSelect: (signal: Signal) => void;
}

export function SignalMarkers({ signals, selected, onSelect }: SignalMarkersProps) {
  const shown = useMemo(() => latestByShip(selected ? [selected, ...signals] : signals), [signals, selected]);
  const sides = useLabelSides(shown);
  return shown.map((signal) => {
    const active = signal.id === selected?.id;
    const side = sides.get(signal.id);
    return (
      <MapMarker key={signal.id} longitude={signal.lon} latitude={signal.lat} zIndex={active ? 4 : 3}>
        <motion.button
          type="button"
          aria-label={`Ouvrir le signal : ${nameOf(signal)}`}
          aria-pressed={active}
          onClick={(event) => {
            event.stopPropagation();
            onSelect(signal);
          }}
          initial={{ opacity: 0, scale: 0.8 }}
          animate={{ opacity: selected && !active ? 0.45 : 1, scale: 1 }}
          whileTap={{ scale: 0.94 }}
          transition={{ type: "spring", bounce: 0, duration: 0.35 }}
          className="relative flex size-11 cursor-pointer items-center justify-center"
        >
          <svg viewBox="0 0 44 44" className="size-10" aria-hidden="true">
            <circle cx="22" cy="22" r="19" fill={active ? "rgb(163 25 91 / 0.12)" : "transparent"} stroke="var(--color-caution)"
              strokeWidth={active ? 2.5 : 1.75} strokeDasharray={active ? undefined : "5.5 4.45"} />
          </svg>
          {side && !(active && signal.ships.length > 1) && (
            <span className={cn("pointer-events-none absolute text-[0.8125rem] leading-tight font-medium whitespace-nowrap text-caution [text-shadow:0_0_3px_var(--color-paper),0_0_3px_var(--color-paper),0_0_4px_var(--color-paper)]", SIDE_CLASSES[side])}>
              {nameOf(signal)}
            </span>
          )}
        </motion.button>
      </MapMarker>
    );
  });
}
