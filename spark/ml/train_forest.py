"""Entraîne l'Isolation Forest sur des trajectoires ordinaires et enregistre le modèle.

TRAIN_SOURCE=db    positions de la table `positions` (source = live par défaut) ;
TRAIN_SOURCE=eval  trafic simulé de evaluation/generate_traffic.py (data/eval/positions.parquet).

Non supervisé : aucune étiquette. Les navires qui ont sauté sont écartés de l'apprentissage, puis le
seuil est le quantile QUANTILE des scores de navires NON vus à l'entraînement (validation croisée par
navire) : sur les navires d'entraînement, les scores seraient trop favorables.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import IsolationForest
from sklearn.model_selection import GroupKFold

from darkfleet_spark import anomalies, gaps, geo
from darkfleet_spark.forest import MODEL_PATH
from darkfleet_spark.sinks import DbConfig
from darkfleet_spark.trajectory import FEATURES, features, is_scorable

QUANTILE = float(os.environ.get("QUANTILE", "0.97"))
MIN_WINDOWS = 300
MIN_TAIL = 5                     # fenêtres au-dessus du seuil : en dessous, il dépend d'un seul navire
TREES, SEED = 200, 42
OUT = Path(os.environ.get("MODEL_OUT", str(MODEL_PATH)))

log = logging.getLogger("train_forest")


def from_db(source: str) -> pd.DataFrame:
    with DbConfig.from_env().connect() as conn:
        cursor = conn.execute(
            """SELECT mmsi, (extract(epoch FROM ts) * 1000)::bigint AS ts_ms, source, ship_name, flag, lat, lon,
                      sog, nav_status, dist_port_nm FROM positions WHERE source = %s""", (source,))
        return pd.DataFrame(cursor.fetchall(), columns=[c.name for c in cursor.description])


def from_eval(path: Path) -> pd.DataFrame:
    df = pd.read_parquet(path)
    nearest = [min(gaps.haversine_nm(la, lo, pla, plo) for _, pla, plo in geo.PORTS) for la, lo in zip(df.lat, df.lon)]
    return df.assign(source="sim", flag=None, dist_port_nm=nearest)


def ship_events(positions: pd.DataFrame) -> dict[int, list[dict]]:
    """Passe chaque navire dans le code de production : mêmes fenêtres qu'en direct."""
    return {int(mmsi): anomalies.step(int(mmsi), None, group.to_dict("records")).events
            for mmsi, group in positions.groupby("mmsi")}


def window_matrix(events: dict[int, list[dict]]) -> tuple[np.ndarray, np.ndarray]:
    rows, ships = [], []
    for mmsi, found in events.items():
        if any(e["kind"] == "saut" for e in found):
            continue
        for e in found:
            values = features(e["win_ts"], e["win_lat"], e["win_lon"], e["win_sog"])
            if is_scorable(values):
                rows.append(values)
                ships.append(mmsi)
    return np.array(rows), np.array(ships)


def new_forest() -> IsolationForest:
    return IsolationForest(n_estimators=TREES, random_state=SEED, n_jobs=1)


def held_out_scores(matrix: np.ndarray, ships: np.ndarray, folds: int = 5) -> np.ndarray:
    scores = np.empty(len(matrix))
    for train, test in GroupKFold(n_splits=folds).split(matrix, groups=ships):
        scores[test] = -new_forest().fit(matrix[train]).score_samples(matrix[test])
    return scores


def train(matrix: np.ndarray, ships: np.ndarray, source: str) -> dict:
    if len(matrix) < MIN_WINDOWS:
        raise SystemExit(f"Seulement {len(matrix)} fenêtres (minimum {MIN_WINDOWS}) : collecter plus de trafic")
    if len(matrix) * (1 - QUANTILE) < MIN_TAIL:
        raise SystemExit(f"{len(matrix)} fenêtres ne suffisent pas pour un seuil au quantile {QUANTILE}")
    threshold = float(np.quantile(held_out_scores(matrix, ships), QUANTILE))
    low, high = np.quantile(matrix, [0.05, 0.95], axis=0)
    info = {"source": source, "windows": len(matrix), "ships": int(len(set(ships))), "quantile": QUANTILE,
            "sklearn": sklearn.__version__, "trained_at": datetime.now(timezone.utc).isoformat(timespec="minutes")}
    return {"model": new_forest().fit(matrix), "threshold": threshold, "features": FEATURES,
            "median": np.median(matrix, axis=0), "spread": np.maximum(high - low, 1e-3), "info": info}


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    source = os.environ.get("TRAIN_SOURCE", "db")
    positions = (from_eval(Path(os.environ.get("EVAL_FILE", "/data/eval/positions.parquet"))) if source == "eval"
                 else from_db(os.environ.get("TRAIN_FEED", "live")))
    log.info("%d positions, %d navires", len(positions), positions.mmsi.nunique())
    saved = train(*window_matrix(ship_events(positions)), source)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    joblib.dump(saved, OUT)
    log.info("Modèle enregistré dans %s : %s, seuil %.3f", OUT, saved["info"], saved["threshold"])
    for name, median, spread in zip(FEATURES, saved["median"], saved["spread"]):
        log.info("  %-13s médiane %.2f, étendue 5-95 %% : %.2f", name, median, spread)


if __name__ == "__main__":
    main()
