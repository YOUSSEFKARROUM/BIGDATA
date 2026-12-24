import { MapPinOff, Ship, WifiOff, type LucideIcon } from "lucide-react";
import { motion } from "motion/react";
import { useState } from "react";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { describe, formatDate, type Signal, type SignalType } from "@/lib/signals";
import { cn } from "@/lib/utils";

const ICONS: Record<SignalType, LucideIcon> = { coupure: WifiOff, rencontre: Ship, position: MapPinOff };

const TABS: { value: string; label: string; type?: SignalType; empty: string }[] = [
  { value: "tous", label: "Tous", empty: "Aucun signal sur les dernières 24 h." },
  { value: "coupures", label: "Coupures", type: "coupure", empty: "Aucune coupure suspecte sur les dernières 24 h." },
  { value: "rencontres", label: "Rencontres", type: "rencontre", empty: "Aucune rencontre suspecte sur les dernières 24 h." },
  { value: "positions", label: "Positions", type: "position", empty: "Aucune position anormale sur les dernières 24 h." },
];

const SETTLE = { type: "spring", bounce: 0, duration: 0.35 } as const;   // sans rebond : aucun geste lancé

interface RowProps {
  signal: Signal;
  unread: boolean;
  selected: boolean;
  onOpen: (signal: Signal) => void;
}

function SignalRow({ signal, unread, selected, onOpen }: RowProps) {
  const Icon = ICONS[signal.type];
  return (
    <motion.li initial={{ opacity: 0 }} animate={{ opacity: 1 }} transition={{ duration: 0.2 }}>
      <button
        type="button"
        aria-pressed={selected}
        onClick={() => onOpen(signal)}
        className={cn(
          "flex w-full cursor-pointer items-start gap-3 px-5 py-3 text-left transition-colors duration-100",
          "hover:bg-water/40 active:bg-water focus-visible:-outline-offset-2",
          selected && "bg-water/70",
        )}
      >
        <span className="mt-0.5 flex size-9 shrink-0 items-center justify-center rounded-full border border-dashed border-caution text-caution">
          <Icon className="size-4" aria-hidden="true" />
        </span>
        <span className="min-w-0 flex-1">
          <span className="block font-medium break-words">{signal.ships.join(" et ")}</span>
          <span className="block text-sm text-pretty">{describe(signal)}</span>
          <span className="mt-0.5 block text-[0.8125rem] text-ink-soft">
            {signal.ongoing ? `En cours depuis le ${formatDate(signal.started_at)}` : formatDate(signal.ended_at ?? signal.started_at)}
          </span>
        </span>
        {unread && (
          <span className="mt-2 size-2 shrink-0 rounded-full bg-caution">
            <span className="sr-only">Pas encore ouvert</span>
          </span>
        )}
      </button>
    </motion.li>
  );
}

interface SignalListProps {
  signals: Signal[] | null;
  read: ReadonlySet<string>;
  error: string | null;
  selectedId: string | null;
  onSelect: (signal: Signal) => void;
}

export function SignalList({ signals, read, error, selectedId, onSelect }: SignalListProps) {
  const [tab, setTab] = useState("tous");
  const all = signals ?? [];
  const unread = all.filter((s) => !read.has(s.id)).length;

  return (
    <section aria-labelledby="signals-title" className="flex min-h-0 flex-1 flex-col border-t border-rule bg-paper">
      <header className="flex items-baseline justify-between gap-3 px-5 pt-4 pb-1">
        <h2 id="signals-title" className="font-chart text-xl font-semibold tracking-[-0.01em]">Signaux sur 24 h</h2>
        {unread > 0 && <span className="shrink-0 text-sm text-caution">{unread} à voir</span>}
      </header>
      {error && <p role="alert" className="mx-5 mb-2 border-l-2 border-caution pl-3 text-sm">{error} Nouvel essai automatique.</p>}
      <Tabs value={tab} onValueChange={setTab} className="flex min-h-0 flex-1 flex-col">
        <TabsList aria-label="Type de signal">
          {TABS.map(({ value, label, type }) => {
            const count = type ? all.filter((s) => s.type === type).length : all.length;
            return (
              <TabsTrigger key={value} value={value} aria-label={`${label} : ${count}`} className="px-1 pt-1 pb-2">
                <span className="block font-chart text-xl leading-tight">{signals ? count : "–"}</span>
                <span className="block text-[0.8125rem]">{label}</span>
                {tab === value && (
                  <motion.span layoutId="signal-tab" transition={SETTLE} className="absolute inset-x-2 -bottom-px h-0.5 bg-ink" />
                )}
              </TabsTrigger>
            );
          })}
        </TabsList>
        {TABS.map(({ value, type, empty }) => {
          const shown = type ? all.filter((s) => s.type === type) : all;
          return (
            <TabsContent key={value} value={value} className="min-h-0 focus-visible:-outline-offset-2 lg:flex-1 lg:overflow-y-auto lg:overscroll-contain">
              {signals && shown.length > 0 && (
                <ul className="divide-y divide-rule">
                  {shown.map((s) => (
                    <SignalRow key={s.id} signal={s} unread={!read.has(s.id)} selected={s.id === selectedId} onOpen={onSelect} />
                  ))}
                </ul>
              )}
              {signals && shown.length === 0 && <p className="px-5 py-8 text-ink-soft">{empty}</p>}
              {!signals && !error && <p className="px-5 py-8 text-ink-soft">Lecture des signaux…</p>}
            </TabsContent>
          );
        })}
      </Tabs>
    </section>
  );
}
