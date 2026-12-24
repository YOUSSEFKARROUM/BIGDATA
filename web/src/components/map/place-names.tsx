import { MapMarker } from "@/components/ui/map";
import { cn } from "@/lib/utils";

const SEAS = [{ name: "Golfe de Finlande", lon: 26.35, lat: 59.71 }];
const COUNTRIES = [
  { name: "Finlande", lon: 25.6, lat: 60.72 },
  { name: "Estonie", lon: 25.9, lat: 59.13 },
  { name: "Russie", lon: 29.35, lat: 59.45 },
];
export const PORTS: { name: string; lon: number; lat: number; anchor: "left" | "right" | "top" | "bottom"; minor?: true }[] = [
  { name: "Hanko", lon: 22.97, lat: 59.82, anchor: "bottom", minor: true },
  { name: "Helsinki", lon: 24.95, lat: 60.17, anchor: "bottom" },
  { name: "Kotka", lon: 26.95, lat: 60.46, anchor: "bottom" },
  { name: "Vyborg", lon: 28.74, lat: 60.71, anchor: "left", minor: true },
  { name: "Primorsk", lon: 28.62, lat: 60.36, anchor: "left", minor: true },
  { name: "Saint-Pétersbourg", lon: 30.25, lat: 59.92, anchor: "right" },
  { name: "Oust-Louga", lon: 28.4, lat: 59.67, anchor: "top", minor: true },
  { name: "Tallinn", lon: 24.76, lat: 59.44, anchor: "top" },
];

export function PlaceNames() {
  return (
    <>
      {SEAS.map((s) => (
        <MapMarker key={s.name} longitude={s.lon} latitude={s.lat}>
          <span className="pointer-events-none font-chart text-lg max-sm:hidden tracking-[0.22em] whitespace-nowrap text-vessel/75 italic lg:text-[1.375rem]">{s.name}</span>
        </MapMarker>
      ))}
      {COUNTRIES.map((c) => (
        <MapMarker key={c.name} longitude={c.lon} latitude={c.lat}>
          <span className="pointer-events-none font-chart text-base tracking-[0.18em] text-[#6f6038]">{c.name}</span>
        </MapMarker>
      ))}
      {PORTS.map((p) => (
        <MapMarker key={p.name} longitude={p.lon} latitude={p.lat} anchor={p.anchor}>
          <span className={cn("pointer-events-none block p-1 text-xs whitespace-nowrap text-ink-soft [text-shadow:0_0_3px_var(--color-land),0_0_3px_var(--color-land)]", p.minor && "max-sm:hidden")}>{p.name}</span>
        </MapMarker>
      ))}
    </>
  );
}
