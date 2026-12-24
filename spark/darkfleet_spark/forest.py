"""Isolation Forest : note les fenêtres de trajectoire et explique chaque alerte.

Apprentissage non supervisé (ml/train_forest.py) : le modèle apprend le trafic ordinaire et donne
un score élevé à ce qui s'en isole. Un score au-dessus du seuil est « rare », pas « coupable ».
Le modèle est un fichier local produit par nos soins : ne jamais charger un fichier joblib reçu
d'ailleurs (il peut exécuter du code).
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import joblib
import numpy as np

from .trajectory import FEATURES, LABELS, features, is_scorable

MODEL_PATH = Path(os.environ.get("FOREST_MODEL", "/opt/app/models/forest.joblib"))

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Forest:
    model: Any
    threshold: float
    median: np.ndarray
    spread: np.ndarray
    info: dict[str, Any]

    def scores(self, matrix: np.ndarray) -> np.ndarray:
        return -self.model.score_samples(matrix)

    def reason(self, values: np.ndarray) -> str:
        """Caractéristique la plus éloignée du trafic ordinaire (en écarts robustes à la médiane)."""
        gap = np.abs(values - self.median) / self.spread
        return LABELS[FEATURES[int(gap.argmax())]]


def load(path: Path = MODEL_PATH) -> Forest | None:
    """None si le modèle n'est pas entraîné : la règle des sauts continue de fonctionner seule."""
    if not path.exists():
        log.warning("Modèle absent (%s) : trajectoires non notées, lancer ml/train_forest.py", path)
        return None
    saved = joblib.load(path)
    if tuple(saved["features"]) != FEATURES:
        raise ValueError(f"Modèle entraîné sur d'autres caractéristiques : {saved['features']}")
    return Forest(saved["model"], saved["threshold"], saved["median"], saved["spread"], saved["info"])


def score_windows(forest: Forest | None, windows: list[dict]) -> tuple[list[dict], int]:
    """Fenêtres au-dessus du seuil, avec score et explication, et nombre de fenêtres notées."""
    if forest is None or not windows:
        return [], 0
    computed = [(w, features(w["win_ts"], w["win_lat"], w["win_lon"], w["win_sog"])) for w in windows]
    computed = [(w, f) for w, f in computed if is_scorable(f)]
    if not computed:
        return [], 0
    matrix = np.array([f for _, f in computed])
    alerts = [
        {**{k: v for k, v in w.items() if not k.startswith("win_")}, "score": round(float(score), 4),
         "threshold": round(forest.threshold, 4), "reason": forest.reason(values),
         "features": {name: round(float(v), 3) for name, v in zip(FEATURES, values)}}
        for (w, _), values, score in zip(computed, matrix, forest.scores(matrix)) if score > forest.threshold
    ]
    return alerts, len(computed)
