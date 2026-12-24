"""Isolation Forest : entraînement, chargement, notation et explication."""

import joblib
import numpy as np
import pytest

from darkfleet_spark import forest
from darkfleet_spark.trajectory import FEATURES
from ml import train_forest
from tests.test_anomalies import row, straight


def noisy(rows, rng):
    """Bruit GPS et vitesse annoncée arrondie : sans lui, les caractéristiques seraient constantes et la
    forêt n'apprendrait rien d'elles."""
    return [{**r, "lat": r["lat"] + rng.normal(0, 0.0003), "sog": r["sog"] + rng.normal(0, 0.2)} for r in rows]


def ordinary_traffic(ships=30):
    """Navires en route droite, de 8 à 20 nœuds."""
    rng = np.random.default_rng(1)
    return {i: train_forest.anomalies.step(
        636000000 + i, None, noisy(straight(120, knots=float(rng.uniform(8, 20))), rng)).events for i in range(ships)}


@pytest.fixture(scope="module")
def model_path(tmp_path_factory):
    matrix, ships = train_forest.window_matrix(ordinary_traffic())
    path = tmp_path_factory.mktemp("model") / "forest.joblib"
    joblib.dump(train_forest.train(matrix, ships, "test"), path)
    return path


def window(rows):
    return {"kind": "fenetre", "mmsi": 1, "ts_ms": rows[-1]["ts_ms"], **{
        f"win_{k}": [r[c] for r in rows] for k, c in (("ts", "ts_ms"), ("lat", "lat"), ("lon", "lon"), ("sog", "sog"))}}


def zigzag():
    return [row(m, 60 + 0.004 * ((m // 3) % 2) * 3, 25 + 0.004 * m, sog=14) for m in range(31)]


def test_ordinary_route_is_not_reported(model_path):
    alerts, scored = forest.score_windows(forest.load(model_path), [window(noisy(straight(31, knots=14), np.random.default_rng(9)))])
    assert (alerts, scored) == ([], 1)


def test_unusual_track_is_reported_with_a_reason(model_path):
    (alert,), _ = forest.score_windows(forest.load(model_path), [window(zigzag())])
    assert alert["score"] > alert["threshold"] and alert["reason"] in forest.LABELS.values()
    assert set(alert["features"]) == set(FEATURES) and "win_ts" not in alert


def test_ship_at_rest_is_not_scored(model_path):
    still = [row(m, 60.0, 25.0, sog=0.1) for m in range(31)]
    assert forest.score_windows(forest.load(model_path), [window(still)]) == ([], 0)


def test_missing_model_disables_scoring_without_error(tmp_path):
    assert forest.load(tmp_path / "absent.joblib") is None
    assert forest.score_windows(None, [window(zigzag())]) == ([], 0)


def test_model_trained_on_other_features_is_refused(model_path, tmp_path):
    saved = {**joblib.load(model_path), "features": ("autre",)}
    joblib.dump(saved, tmp_path / "old.joblib")
    with pytest.raises(ValueError):
        forest.load(tmp_path / "old.joblib")


def test_ships_that_jumped_are_left_out_of_training():
    events = {1: [{"kind": "saut"}], 2: train_forest.anomalies.step(2, None, straight(40)).events}
    assert set(train_forest.window_matrix(events)[1]) == {2}


def test_too_little_data_is_refused():
    with pytest.raises(SystemExit):
        train_forest.train(np.ones((10, len(FEATURES))), np.arange(10), "test")


def test_threshold_resting_on_too_few_windows_is_refused(monkeypatch):
    """Régression : 99,5 % de 303 fenêtres = le seul navire le plus bizarre ; les cercles passaient inaperçus."""
    matrix, ships = train_forest.window_matrix(ordinary_traffic())
    monkeypatch.setattr(train_forest, "QUANTILE", 1 - 1 / len(matrix))
    with pytest.raises(SystemExit, match="seuil"):
        train_forest.train(matrix, ships, "test")
