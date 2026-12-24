import { useEffect, useState } from "react";
import { useMap } from "@/components/ui/map";

interface Tick {
  from: number;
  to: number;
  dark: boolean;
  label: string | null;
}

interface Frame {
  width: number;
  height: number;
  horizontal: Tick[];
  vertical: Tick[];
}

const STEPS_MIN = [1, 5, 10, 30];                    // pas du cadre, en minutes d'arc
const SMALLEST_PX = 26;
const LABEL_EVERY: Record<number, number> = { 1: 5, 5: 30, 10: 60, 30: 60 };

export function formatDegrees(minutes: number, hemisphere: "N" | "E"): string {
  const rest = Math.round(minutes % 60);
  return `${Math.floor(minutes / 60)}°${rest ? `${String(rest).padStart(2, "0")}′` : ""}${hemisphere}`;
}

function ticks(start: number, end: number, step: number, hemisphere: "N" | "E", project: (minutes: number) => number): Tick[] {
  const result: Tick[] = [];
  for (let minute = Math.floor((start * 60) / step) * step; minute < end * 60; minute += step) {
    const [a, b] = [project(minute), project(minute + step)];
    result.push({ from: Math.min(a, b), to: Math.max(a, b), dark: (minute / step) % 2 === 0,
      label: minute % (LABEL_EVERY[step] ?? 60) === 0 ? formatDegrees(minute, hemisphere) : null });
  }
  return result;
}

/** Cadre gradué en latitude et longitude, comme le bord d'une carte marine imprimée. */
export function ChartFrame() {
  const map = useMap();
  const [frame, setFrame] = useState<Frame | null>(null);

  useEffect(() => {
    const update = () => {
      const bounds = map.getBounds();
      const { clientWidth: width, clientHeight: height } = map.getContainer();
      const pxPerMinute = width / ((bounds.getEast() - bounds.getWest()) * 60);
      const step = STEPS_MIN.find((s) => s * pxPerMinute >= SMALLEST_PX) ?? 30;
      setFrame({
        width, height,
        horizontal: ticks(bounds.getWest(), bounds.getEast(), step, "E", (m) => map.project([m / 60, bounds.getSouth()]).x),
        vertical: ticks(bounds.getSouth(), bounds.getNorth(), step, "N", (m) => map.project([bounds.getWest(), m / 60]).y),
      });
    };
    update();
    map.on("move", update);
    map.on("resize", update);
    return () => {
      map.off("move", update);
      map.off("resize", update);
    };
  }, [map]);

  if (!frame) return null;
  const { width, height, horizontal, vertical } = frame;
  const fill = (dark: boolean) => (dark ? "var(--color-ink)" : "var(--color-paper)");
  return (
    <svg className="pointer-events-none absolute inset-0 z-10 overflow-visible" width={width} height={height} aria-hidden="true">
      <defs>
        <clipPath id="chart-frame"><rect x={0} y={0} width={width} height={height} /></clipPath>
      </defs>
      <g clipPath="url(#chart-frame)" stroke="var(--color-ink)" strokeWidth={0.75}>
        {horizontal.map((t) => [0, height - 6].map((y) => <rect key={`${t.from}-${y}`} x={t.from} y={y} width={t.to - t.from} height={6} fill={fill(t.dark)} />))}
        {vertical.map((t) => [0, width - 6].map((x) => <rect key={`${t.from}-${x}`} x={x} y={t.from} width={6} height={t.to - t.from} fill={fill(t.dark)} />))}
        <rect x={0.4} y={0.4} width={width - 0.8} height={height - 0.8} fill="none" />
      </g>
      <g className="hidden text-xs lg:block" fill="var(--color-ink-soft)">
        {horizontal.map((t) => t.label && t.from > 16 && t.from < width - 16 && (
          <text key={t.from} x={t.from} y={-9} textAnchor="middle">{t.label}</text>
        ))}
        {vertical.map((t) => t.label && t.to > 24 && t.to < height - 16 && (
          <text key={t.from} transform={`translate(${width + 17} ${t.to}) rotate(-90)`} textAnchor="middle">{t.label}</text>
        ))}
      </g>
    </svg>
  );
}
