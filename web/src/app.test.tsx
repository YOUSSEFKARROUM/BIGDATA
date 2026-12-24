import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { App } from "./app";

// jsdom n'a pas WebGL : la carte est vérifiée dans un vrai navigateur.
vi.mock("@/components/map/chart-map", () => ({ default: () => <div>carte</div> }));

const signals = [{ id: "c1", type: "coupure", verdict: "suspecte", ships: ["TEST A"], mmsi: [1], started_at: "2026-12-22T12:00:00Z", ended_at: null,
  ongoing: true, lat: 60, lon: 26, facts: { minutes: 40, neighbors_heard: 3 } }];
const answers: Record<string, unknown> = {
  "/api/signals": { success: true, data: signals, error: null, meta: {} },
  "/api/vessels": { success: true, data: [], error: null, meta: { total: 271, positions_last_hour: 9000, last_position_at: "2026-12-22T12:40:00Z", delay_s: 24 } },
  "/api/tracks": { success: true, data: [{ mmsi: 1, points: [{ ts: "2026-12-22T11:00:00Z", lat: 60, lon: 25 }, { ts: "2026-12-22T12:00:00Z", lat: 60, lon: 26 }] }], error: null },
};

beforeEach(() => {
  localStorage.clear();
  vi.stubGlobal("matchMedia", () => ({ matches: true, addEventListener: vi.fn(), removeEventListener: vi.fn(), addListener: vi.fn(), removeListener: vi.fn() }));
  vi.stubGlobal("fetch", vi.fn(async (url: string) => new Response(JSON.stringify(answers[url.split("?")[0]]))));
});
afterEach(() => vi.unstubAllGlobals());

test("ouvrir un signal montre l'explication et le trajet, Échap la referme, le signal reste lu", async () => {
  const user = userEvent.setup();
  const { unmount } = render(<App />);
  expect(await screen.findByText("271 navires suivis")).toBeInTheDocument();
  await user.click(await screen.findByRole("button", { name: /TEST A/ }));
  expect(screen.getByRole("heading", { name: "TEST A" })).toHaveFocus();
  expect(screen.getByText("Seuil : 15 min ou plus")).toBeInTheDocument();
  expect(await screen.findByRole("button", { name: "Rejouer le trajet" })).toBeInTheDocument();
  await user.keyboard("{Escape}");
  await vi.waitFor(() => expect(screen.queryByText("Ce qui a été mesuré")).not.toBeInTheDocument());
  await vi.waitFor(() => expect(screen.getByRole("button", { name: /TEST A/ })).toHaveFocus());
  unmount();
  render(<App />);
  await screen.findByRole("button", { name: /TEST A/ });
  expect(screen.queryByText(/à voir/)).not.toBeInTheDocument();
});

test("base en panne : message clair", async () => {
  vi.stubGlobal("fetch", vi.fn(async () => new Response(JSON.stringify({ success: false, data: null, error: "La base de données ne répond pas.", meta: null }), { status: 503 })));
  render(<App />);
  expect((await screen.findAllByRole("alert"))[0]).toHaveTextContent("La base de données ne répond pas.");
});
