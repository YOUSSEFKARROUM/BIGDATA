export type Side = "bottom" | "top" | "right" | "left";

export interface Box {
  x: number;
  y: number;
  w: number;
  h: number;
}

export interface Labelled {
  id: string;
  x: number;
  y: number;
  width: number;
}

/** Texte déjà imprimé sur la carte (nom de port), à ne pas recouvrir. */
export type Obstacle = Box;

const RADIUS = 20;
const HEIGHT = 18;
const SIDES: Side[] = ["bottom", "top", "right", "left"];

function labelBox({ x, y, width }: Labelled, side: Side): Box {
  if (side === "bottom") return { x: x - width / 2, y: y + RADIUS, w: width, h: HEIGHT };
  if (side === "top") return { x: x - width / 2, y: y - RADIUS - HEIGHT, w: width, h: HEIGHT };
  return { x: side === "right" ? x + RADIUS + 2 : x - RADIUS - 2 - width, y: y - HEIGHT / 2, w: width, h: HEIGHT };
}

const overlaps = (a: Box, b: Box) => a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

/** Place chaque nom du côté libre de son cercle. Un nom sans place libre est omis (il reste dans la liste). */
export function placeLabels(points: Labelled[], obstacles: Obstacle[] = []): Map<string, Side> {
  const circles = points.map((p) => ({ x: p.x - RADIUS, y: p.y - RADIUS, w: 2 * RADIUS, h: 2 * RADIUS, id: p.id }));
  const taken: Box[] = [...obstacles];
  const sides = new Map<string, Side>();
  for (const point of points) {
    const side = SIDES.find((s) => {
      const box = labelBox(point, s);
      return !taken.some((t) => overlaps(t, box)) && !circles.some((c) => c.id !== point.id && overlaps(c, box));
    });
    if (!side) continue;
    taken.push(labelBox(point, side));
    sides.set(point.id, side);
  }
  return sides;
}
