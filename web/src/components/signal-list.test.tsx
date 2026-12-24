import { render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { expect, test, vi } from "vitest";
import type { Signal } from "@/lib/signals";
import { describe as describeSignal } from "@/lib/signals";
import { SignalList } from "./signal-list";

const base = { mmsi: [1], started_at: "2026-12-22T16:29:33Z", ended_at: "2026-12-22T19:11:34Z", ongoing: false, lat: 59.8, lon: 26 };
const signals: Signal[] = [
  { ...base, id: "r1", type: "rencontre", verdict: "transbordement_suspect", ships: ["TEST A", "TEST B"], facts: { minutes: 162, distance_m: 35 } },
  { ...base, id: "p1", type: "position", verdict: "positions_incoherentes", ships: ["TEST C"], facts: { events: 52, max_distance_nm: 8.2 } },
];
const setup = (props = {}) =>
  render(<SignalList signals={signals} read={new Set<string>()} error={null} selectedId={null} onSelect={() => {}} {...props} />);

test("affiche tous les signaux avec le fait observé", () => {
  setup();
  expect(screen.getByRole("button", { name: /TEST A et TEST B/ })).toHaveTextContent("À 35 m l'un de l'autre pendant 2 h 42");
  expect(screen.getByRole("button", { name: /TEST C/ })).toHaveTextContent("52 sauts de position impossibles, jusqu'à 8,2 milles");
});

test("chaque onglet compte et filtre un type de signal", async () => {
  setup();
  expect(screen.getByRole("tab", { name: "Tous : 2" })).toHaveAttribute("aria-selected", "true");
  await userEvent.click(screen.getByRole("tab", { name: "Positions : 1" }));
  expect(screen.queryByText("TEST A et TEST B")).not.toBeInTheDocument();
  expect(screen.getByText("TEST C")).toBeInTheDocument();
});

test("un onglet vide l'explique au lieu de rester blanc", async () => {
  setup();
  await userEvent.click(screen.getByRole("tab", { name: "Coupures : 0" }));
  expect(screen.getByRole("tabpanel")).toHaveTextContent("Aucune coupure suspecte");
});

test("ouvrir un signal le transmet, et un signal lu n'est plus à voir", async () => {
  const onSelect = vi.fn();
  setup({ onSelect, read: new Set(["p1"]) });
  expect(screen.getByText("1 à voir")).toBeInTheDocument();
  const row = screen.getByRole("button", { name: /TEST C/ });
  expect(within(row).queryByText("Pas encore ouvert")).not.toBeInTheDocument();
  await userEvent.click(row);
  expect(onSelect).toHaveBeenCalledWith(signals[1]);
});

test("une panne garde les derniers signaux et prévient", () => {
  setup({ error: "La base de données ne répond pas." });
  expect(screen.getByRole("alert")).toHaveTextContent("La base de données ne répond pas.");
  expect(screen.getByText("TEST C")).toBeInTheDocument();
});

test("premier chargement et panne dès le départ", () => {
  const { rerender } = setup({ signals: null });
  expect(screen.getByText("Lecture des signaux…")).toBeInTheDocument();
  rerender(<SignalList signals={null} read={new Set<string>()} error="Le serveur ne répond pas." selectedId={null} onSelect={() => {}} />);
  expect(screen.queryByText("Lecture des signaux…")).not.toBeInTheDocument();
});

test("un silence en partie non écouté n'annonce que le temps d'écoute", () => {
  const gap: Signal = { ...base, id: "c1", type: "coupure", verdict: "suspecte", ships: ["TEST D"], ongoing: true, facts: { minutes: 24 } };
  expect(describeSignal(gap)).toBe("Balise muette depuis 24\u00a0min");
  expect(describeSignal({ ...gap, facts: { minutes: 24, listening_interrupted: true } })).toBe("Balise muette pendant nos 24\u00a0min d'écoute");
});
