"""Caractéristiques d'une fenêtre de trajectoire (30 min), entrées de l'Isolation Forest.

Elles ne dépendent ni du lieu ni du cap absolu : le modèle apprend une façon de naviguer,
pas une carte. Écrites avec numpy seul, donc identiques à l'entraînement et en direct.
"""

from __future__ import annotations

from typing import Sequence

import numpy as np

EARTH_RADIUS_NM = 3440.065
MOVING_KN = 1.0                  # en dessous, le cap calculé n'est que du bruit GPS
MIN_PATH_NM = 0.2                # trajet trop court pour que la rectitude ait un sens
MIN_SOG_GAP_KN = 2.0

FEATURES = ("speed_mean", "speed_std", "straightness", "turn_mean", "stop_share", "sog_gap", "swerve")
LABELS = {
    "speed_mean": "vitesse inhabituelle", "speed_std": "vitesse très irrégulière",
    "straightness": "trajet qui revient sur lui-même", "turn_mean": "changements de cap continuels",
    "stop_share": "arrêts en pleine mer", "sog_gap": "vitesse annoncée différente du déplacement réel",
    "swerve": "virages serrés à vitesse de route",
}


def _distance_nm(lat1, lon1, lat2, lon2):
    p1, p2 = np.radians(lat1), np.radians(lat2)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_RADIUS_NM * np.arcsin(np.sqrt(a))


def features(ts_ms: Sequence[int], lat: Sequence[float], lon: Sequence[float],
             sog: Sequence[float]) -> tuple[float, ...]:
    """Valeurs dans l'ordre de FEATURES. Au moins 3 points, triés par temps croissant."""
    ts, la, lo = (np.asarray(x, dtype=float) for x in (ts_ms, lat, lon))
    reported = np.asarray([np.nan if s is None else s for s in sog], dtype=float)
    hours = np.diff(ts) / 3_600_000
    dist = _distance_nm(la[:-1], lo[:-1], la[1:], lo[1:])
    speed = dist / hours
    path = dist.sum()
    net = _distance_nm(la[0], lo[0], la[-1], lo[-1])

    heading = np.arctan2(np.diff(lo) * np.cos(np.radians(la[:-1])), np.diff(la))
    heading = heading[speed > MOVING_KN]
    turns = np.abs((np.diff(heading) + np.pi) % (2 * np.pi) - np.pi)

    turn_mean = float(np.degrees(turns.mean())) if turns.size else 0.0
    speed_mean = float(np.average(speed, weights=hours))

    announced = (reported[:-1] + reported[1:]) / 2
    gap = np.abs(announced - speed)[~np.isnan(announced)]
    return (
        speed_mean,
        float(speed.std()),
        float(net / path) if path >= MIN_PATH_NM else 1.0,
        turn_mean,
        float((speed <= MOVING_KN).mean()),
        float(np.median(gap)) if gap.size else 0.0,
        # Virer est banal à 3 nœuds, pas à 14. Une Isolation Forest coupe une variable à la fois :
        # sans ce produit, elle ne voit pas la combinaison.
        turn_mean * speed_mean,
    )


def is_scorable(values: Sequence[float]) -> bool:
    """Un navire réellement à l'arrêt n'a pas de trajectoire à juger. Un navire qui annonce une
    vitesse sans bouger en a une."""
    named = dict(zip(FEATURES, values))
    return named["speed_mean"] >= MOVING_KN or named["sog_gap"] >= MIN_SOG_GAP_KN
