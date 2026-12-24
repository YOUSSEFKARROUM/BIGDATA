"""Trajectoires anormales injectées dans le simulateur (vérité terrain du détecteur [4]).

Positions falsifiées (le navire suit sa route, sa balise ment) :
- decalage : position déplacée de 8 à 15 NM ;
- clone    : un second navire, loin de là, émet avec le même MMSI ;
- fige     : position figée alors que la vitesse annoncée reste celle de la route.
Manœuvres réelles :
- cercles  : le navire tourne en rond ;
- zigzag   : changements de cap de grande amplitude toutes les 3 min.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .simulator import Ship

KINDS = ("decalage", "clone", "fige", "cercles", "zigzag")
FALSIFIED = ("decalage", "clone", "fige")
FALSIFIED_S = (12 * 60, 25 * 60)
MANOEUVRE_S = (45 * 60, 60 * 60)         # le modèle juge des fenêtres de 30 min
CIRCLE_DEG_PER_S = 0.4                   # un tour en 15 min
ZIGZAG_DEG, ZIGZAG_PERIOD_S = 60.0, 360.0
CLONE_AREA = ((59.65, 23.5), (60.0, 28.0))
CLONE_MIN_DEG_LON = 0.8


@dataclass
class Odd:
    kind: str
    until: float
    lat: float = 0.0                     # décalage, position du clone ou position figée
    lon: float = 0.0
    age_s: float = 0.0
    alternate: bool = False


def _falsified_point(kind: str, ship: Ship, rng: random.Random) -> tuple[float, float]:
    if kind == "decalage":
        size = rng.uniform(8, 15) / 60
        return (-size if ship.lat > 59.9 else size), 0.0
    if kind == "clone":
        (lat_min, lon_min), (lat_max, lon_max) = CLONE_AREA
        while True:
            point = rng.uniform(lat_min, lat_max), rng.uniform(lon_min, lon_max)
            if abs(point[1] - ship.lon) > CLONE_MIN_DEG_LON:
                return point
    return ship.lat, ship.lon


def maybe_start(ship: Ship, now: float, dt: float, rng: random.Random, rate_per_hour: float,
                kinds: tuple[str, ...] = KINDS) -> Odd | None:
    """Un cargo en route, balise allumée, pas sur sa dernière étape."""
    eligible = (ship.behaviour == "transit" and ship.odd is None and ship.dark_until <= now
                and ship.target < len(ship.route) - 1)
    if not eligible or rng.random() >= rate_per_hour * dt / 3600:
        return None
    kind = rng.choice(kinds)
    duration = rng.uniform(*(FALSIFIED_S if kind in FALSIFIED else MANOEUVRE_S))
    lat, lon = _falsified_point(kind, ship, rng)
    ship.odd = Odd(kind, now + duration, lat, lon)
    return ship.odd


def stop_if_over(ship: Ship, now: float) -> None:
    if ship.odd is not None and now >= ship.odd.until:
        ship.odd = None


def course(ship: Ship, bearing: float, dt: float) -> float:
    """Cap réellement suivi, compte tenu de la manœuvre en cours."""
    if ship.odd is None:
        return bearing
    ship.odd.age_s += dt
    if ship.odd.kind == "cercles":
        return (ship.cog + CIRCLE_DEG_PER_S * dt) % 360
    if ship.odd.kind == "zigzag":
        return (bearing + ZIGZAG_DEG * math.copysign(1, math.sin(2 * math.pi * ship.odd.age_s / ZIGZAG_PERIOD_S))) % 360
    return bearing


def reported_position(ship: Ship) -> tuple[float, float]:
    """Position diffusée par la balise."""
    odd = ship.odd
    if odd is None or odd.kind not in FALSIFIED:
        return ship.lat, ship.lon
    if odd.kind == "decalage":
        return ship.lat + odd.lat, ship.lon + odd.lon
    if odd.kind == "clone":
        odd.alternate = not odd.alternate        # les deux émetteurs sont reçus tour à tour
        return (odd.lat, odd.lon) if odd.alternate else (ship.lat, ship.lon)
    return odd.lat, odd.lon
