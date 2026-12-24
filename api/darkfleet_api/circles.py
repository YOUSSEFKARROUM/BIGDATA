"""Cercle dessiné par de fausses positions.

Un leurrage GPS fait souvent « tourner » les navires sur un cercle presque parfait, parfois sur la terre.
RANSAC : on trace le cercle qui passe par 3 positions tirées au hasard, on compte celles qui tombent dessus,
on garde le meilleur, puis on l'ajuste par moindres carrés. Les vraies positions mêlées aux fausses ne gênent pas.
"""

from __future__ import annotations

import math
import random
from collections.abc import Sequence

from pydantic import BaseModel

MIN_POINTS = 25
MAX_POINTS = 400                     # au-delà, on prend un point sur n
TRIALS = 400
MIN_RADIUS_NM, MAX_RADIUS_NM = 0.5, 10.0
TOLERANCE = 0.03                     # une position est « sur » le cercle à 3 % du rayon près
MIN_SHARE = 0.45
SECTORS, MIN_SECTORS = 12, 10        # le tour doit être presque complet
METERS_PER_NM = 1852

Point = tuple[float, float]


class Circle(BaseModel):
    lat: float
    lon: float
    radius_nm: float
    share: float                     # part des positions situées sur le cercle
    mean_error_m: int


def through(points: Sequence[Point]) -> tuple[float, float, float] | None:
    """Cercle (x, y, rayon) des moindres carrés : x² + y² = 2ax + 2by + c. Exact pour 3 points."""
    n = len(points)
    mx, my = sum(p[0] for p in points) / n, sum(p[1] for p in points) / n
    centered = [(x - mx, y - my) for x, y in points]
    suu, svv = sum(u * u for u, _ in centered), sum(v * v for _, v in centered)
    suv = sum(u * v for u, v in centered)
    determinant = suu * svv - suv * suv
    if determinant < 1e-9:           # points alignés ou confondus
        return None
    su = sum(u * (u * u + v * v) for u, v in centered) / 2
    sv = sum(v * (u * u + v * v) for u, v in centered) / 2
    a, b = (su * svv - sv * suv) / determinant, (sv * suu - su * suv) / determinant
    return a + mx, b + my, math.sqrt(a * a + b * b + (suu + svv) / n)


def on_circle(points: Sequence[Point], circle: tuple[float, float, float]) -> list[Point]:
    x, y, radius = circle
    return [p for p in points if abs(math.hypot(p[0] - x, p[1] - y) - radius) <= TOLERANCE * radius]


def best_circle(points: Sequence[Point]) -> tuple[tuple[float, float, float], list[Point]] | None:
    rng = random.Random(0)           # même trajet, même réponse
    best = None
    for _ in range(TRIALS):
        circle = through(rng.sample(points, 3))
        if circle is None or not MIN_RADIUS_NM <= circle[2] <= MAX_RADIUS_NM:
            continue
        members = on_circle(points, circle)
        if best is None or len(members) > len(best[1]):
            best = circle, members
    if best is None or len(best[1]) < 3:
        return None
    fitted = through(best[1])
    # L'ajustement déplace le cercle : son rayon doit rester plausible.
    return None if fitted is None or not MIN_RADIUS_NM <= fitted[2] <= MAX_RADIUS_NM else (fitted, on_circle(points, fitted))


def find_circle(positions: Sequence[Point]) -> Circle | None:
    """Cercle suivi par une bonne partie des positions (lat, lon), ou None pour un trajet ordinaire."""
    if len(positions) < MIN_POINTS:
        return None
    kept = positions[:: math.ceil(len(positions) / MAX_POINTS)]
    lat0, lon0 = kept[0]
    scale = 60 * math.cos(math.radians(lat0))
    points = [((lon - lon0) * scale, (lat - lat0) * 60) for lat, lon in kept]
    found = best_circle(points)
    if found is None:
        return None
    (x, y, radius), members = found
    sectors = {int((math.atan2(py - y, px - x) + math.pi) / (2 * math.pi) * SECTORS) % SECTORS for px, py in members}
    share = len(members) / len(points)
    if share < MIN_SHARE or len(sectors) < MIN_SECTORS:
        return None
    error = sum(abs(math.hypot(px - x, py - y) - radius) for px, py in members) / len(members)
    return Circle(lat=round(lat0 + y / 60, 5), lon=round(lon0 + x / scale, 5), radius_nm=round(radius, 2),
                  share=round(share, 2), mean_error_m=round(error * METERS_PER_NM))
