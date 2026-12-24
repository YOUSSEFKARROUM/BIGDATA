import { act, render, screen } from "@testing-library/react";
import { expect, test } from "vitest";
import type { Track } from "./traffic";
import { useReplay } from "./use-replay";

const point = (ts: string, lon: number) => ({ ts, lat: 60, lon });
const tracks: Track[] = [{ mmsi: 1, points: [point("2026-12-22T15:00:00Z", 27), point("2026-12-22T16:00:00Z", 28)] }];

test("le rejeu avance sans redessiner toute la page", async () => {
  // Arrange
  let renders = 0;
  function Page() {
    renders += 1;
    const replay = useReplay(tracks);
    (window as unknown as { now: () => number }).now = () => replay.time.get();
    return <button type="button" onClick={replay.toggle}>jouer</button>;
  }
  render(<Page />);
  const end = (window as unknown as { now: () => number }).now();
  const before = renders;

  // Act
  await act(async () => {
    screen.getByRole("button").click();
    await new Promise((resolve) => setTimeout(resolve, 500));
  });

  // Assert : le temps a défilé, la page n'a été redessinée que pour changer le bouton
  expect((window as unknown as { now: () => number }).now()).toBeLessThan(end);
  expect(renders - before).toBeLessThanOrEqual(2);
});
