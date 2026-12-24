import { AnimatePresence, MotionConfig } from "motion/react";
import { lazy, Suspense, useEffect, useRef, useState } from "react";
import { Brand } from "@/components/brand";
import { LiveStatus } from "@/components/live-status";
import { SignalDetail } from "@/components/signal-detail";
import { SignalList } from "@/components/signal-list";
import type { Signal } from "@/lib/signals";
import { useTracks, type Vessel, type VesselsMeta } from "@/lib/traffic";
import { usePolling } from "@/lib/use-polling";
import { useReplay } from "@/lib/use-replay";
import { useReadSignals } from "@/lib/use-read-signals";

const ChartMap = lazy(() => import("@/components/map/chart-map"));
const REFRESH_MS = 15_000;

export function App() {
  const signals = usePolling<Signal[], unknown>("/api/signals?hours=24", REFRESH_MS);
  const traffic = usePolling<Vessel[], VesselsMeta>("/api/vessels", REFRESH_MS);
  const [opened, setOpened] = useState<Signal | null>(null);
  const [read, markRead] = useReadSignals();
  // Version la plus récente du signal ouvert ; s'il sort des 24 h, on garde celle affichée.
  const selected = opened && (signals.data?.find((s) => s.id === opened.id) ?? opened);
  const tracks = useTracks(selected);
  const replay = useReplay(tracks);
  const main = useRef<HTMLElement>(null);
  // Sur téléphone, la carte est au-dessus de la fiche : on y remonte à l'ouverture d'un signal.
  useEffect(() => {
    if (opened && !window.matchMedia("(min-width: 1024px)").matches) main.current?.scrollIntoView({ block: "start" });
  }, [opened]);
  const opener = useRef<Element | null>(null);
  const open = (signal: Signal) => {
    opener.current = document.activeElement;
    markRead(signal.id);
    setOpened(signal);
  };
  const close = () => {
    setOpened(null);
    // Au clavier, on revient sur la ligne d'où l'on vient.
    requestAnimationFrame(() => opener.current instanceof HTMLElement && opener.current.focus());
  };

  return (
    <MotionConfig reducedMotion="user">
      <div className="flex flex-col lg:grid lg:h-dvh lg:grid-cols-[23.5rem_1fr]">
        <aside className="contents lg:flex lg:min-h-0 lg:flex-col lg:border-r lg:border-rule lg:bg-paper">
          <header className="order-1 space-y-4 bg-paper px-5 pt-5 pb-4">
            <Brand />
            <LiveStatus meta={traffic.meta} error={traffic.error} />
          </header>
          <div className={selected ? "order-4 max-lg:hidden lg:flex lg:min-h-0 lg:flex-1 lg:flex-col" : "order-4 lg:flex lg:min-h-0 lg:flex-1 lg:flex-col"}>
            <SignalList signals={signals.data} error={signals.error} read={read} selectedId={selected?.id ?? null} onSelect={open} />
          </div>
          <footer className="order-5 border-t border-rule bg-paper px-5 py-3 text-[0.8125rem] leading-snug text-ink-soft">
            <p>Des signaux statistiques, pas des accusations.</p>
            <p>
              Source: <a className="underline underline-offset-2 hover:text-ink" href="https://www.digitraffic.fi/en/">Fintraffic / digitraffic.fi</a>, license{" "}
              <a className="underline underline-offset-2 hover:text-ink" href="https://creativecommons.org/licenses/by/4.0/">CC 4.0 BY</a>. Trait de côte : GSHHG.
            </p>
          </footer>
        </aside>
        <main ref={main} className="order-2 lg:relative lg:bg-paper lg:pt-7 lg:pr-7 lg:pb-3 lg:pl-3">
          <div className="h-[42dvh] min-h-72 lg:h-full">
            <Suspense fallback={<p className="p-5 text-ink-soft">Ouverture de la carte…</p>}>
              <ChartMap vessels={traffic.data ?? []} signals={signals.data ?? []} selected={selected} tracks={tracks} time={replay.time} onSelect={open} />
            </Suspense>
          </div>
          <AnimatePresence mode="popLayout" initial={false}>
            {selected && (
              <SignalDetail key={selected.id} signal={selected} circle={tracks?.[0]?.circle ?? null} replay={replay} loadingTrack={tracks === null} onClose={close}
                className="max-lg:rounded-none max-lg:border-x-0 lg:absolute lg:top-11 lg:right-11 lg:z-20 lg:max-h-[calc(100%-5.5rem)] lg:w-[22.5rem]" />
            )}
          </AnimatePresence>
        </main>
      </div>
    </MotionConfig>
  );
}
