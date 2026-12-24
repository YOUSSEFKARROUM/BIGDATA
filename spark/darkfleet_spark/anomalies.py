"""Détecteur [4] : positions impossibles (règle) et fenêtres de trajectoire (pour le modèle).

Un état par navire (applyInPandasWithState), comme pour les coupures :
- « saut » : le navire aurait dû dépasser MAX_SPEED_KN pour aller d'une position à la suivante.
  Causes possibles : brouillage ou leurrage GPS, position falsifiée, deux navires qui partagent le
  même MMSI. `returned` indique un retour sur la piste d'avant le saut ;
- « fenetre » : toutes les 5 min, les 30 dernières minutes échantillonnées à 1 point par minute,
  jugées ensuite par l'Isolation Forest (voir forest.py). Un saut vide la fenêtre : le même fait
  ne doit pas produire deux alertes.

La logique (`step`) est en Python pur, testée sans Spark.
"""

from __future__ import annotations

import math
from bisect import bisect_left
from dataclasses import dataclass, replace
from typing import Iterator

import pandas as pd
from pyspark.sql import types as T

from .gaps import STATIONARY_NAV_STATUS, haversine_nm
from .groups import rows_of

MAX_SPEED_KN = 60.0                      # au-dessus des ferries rapides (~42 nœuds)
MIN_JUMP_NM = 1.0                        # en dessous : bruit d'horodatage entre récepteurs
AIRCRAFT_MID = 111                       # 111xxxxxx : avions et hélicoptères de secours
SAMPLE_MS = 60_000                       # un point par minute
WINDOW_MS = 30 * 60_000
MIN_SPAN_MS = 27 * 60_000                # l'échantillonnage n'est jamais exactement d'une minute
EVAL_EVERY_MS = 5 * 60_000
MAX_SILENCE_MS = 10 * 60_000             # au-delà, on ne relie pas les deux morceaux de route
MIN_POINTS = 10
PORT_EXCLUSION_NM = 2.0
STATE_TTL_MS = 2 * 3600 * 1000

INPUT_COLUMNS = ["ts_ms", "source", "ship_name", "flag", "lat", "lon", "sog", "nav_status", "dist_port_nm"]


@dataclass(frozen=True)
class TrackState:
    last_ts: int
    last_lat: float
    last_lon: float
    alt_ts: int | None = None            # piste quittée lors du dernier saut
    alt_lat: float | None = None
    alt_lon: float | None = None
    last_eval: int = 0
    win_ts: tuple[int, ...] = ()
    win_lat: tuple[float, ...] = ()
    win_lon: tuple[float, ...] = ()
    win_sog: tuple[float | None, ...] = ()


@dataclass(frozen=True)
class StepResult:
    events: list[dict]
    state: TrackState | None


def _clean(value):
    return None if value is None or (isinstance(value, float) and math.isnan(value)) else value


def _speed_kn(ts1: int, lat1: float, lon1: float, row: dict) -> tuple[float, float]:
    distance = haversine_nm(lat1, lon1, row["lat"], row["lon"])
    return distance, distance / ((row["ts_ms"] - ts1) / 3_600_000)


def _base_event(kind: str, mmsi: int, row: dict) -> dict:
    return {"kind": kind, "mmsi": mmsi, "source": row.get("source") or "live",
            "ship_name": _clean(row.get("ship_name")), "flag": _clean(row.get("flag")),
            "ts_ms": int(row["ts_ms"]), "lat": float(row["lat"]), "lon": float(row["lon"])}


def _jump(mmsi: int, state: TrackState, row: dict) -> dict | None:
    distance, speed = _speed_kn(state.last_ts, state.last_lat, state.last_lon, row)
    if distance < MIN_JUMP_NM or speed <= MAX_SPEED_KN:
        return None
    returned = (state.alt_ts is not None
                and _speed_kn(state.alt_ts, state.alt_lat, state.alt_lon, row)[1] <= MAX_SPEED_KN)
    return {**_base_event("saut", mmsi, row), "from_lat": state.last_lat, "from_lon": state.last_lon,
            "distance_nm": round(distance, 2), "speed_kn": round(speed, 1), "returned": returned,
            "elapsed_s": (row["ts_ms"] - state.last_ts) / 1000}


def _extend_window(state: TrackState, row: dict) -> TrackState:
    """Ajoute la position (au plus une par minute) et oublie ce qui a plus de 30 min."""
    dist_port = _clean(row.get("dist_port_nm"))
    ignored = (_clean(row.get("nav_status")) in STATIONARY_NAV_STATUS
               or (dist_port is not None and dist_port < PORT_EXCLUSION_NM))
    if ignored:
        return replace(state, win_ts=(), win_lat=(), win_lon=(), win_sog=())
    ts = int(row["ts_ms"])
    if state.win_ts and ts - state.win_ts[-1] < SAMPLE_MS:
        return state
    broken = bool(state.win_ts) and ts - state.win_ts[-1] > MAX_SILENCE_MS
    first = len(state.win_ts) if broken else bisect_left(state.win_ts, ts - WINDOW_MS)
    return replace(
        state, win_ts=state.win_ts[first:] + (ts,), win_lat=state.win_lat[first:] + (float(row["lat"]),),
        win_lon=state.win_lon[first:] + (float(row["lon"]),), win_sog=state.win_sog[first:] + (_clean(row.get("sog")),))


def _window_due(state: TrackState, ts: int) -> bool:
    return (len(state.win_ts) >= MIN_POINTS and state.win_ts[-1] == ts
            and ts - state.win_ts[0] >= MIN_SPAN_MS and ts - state.last_eval >= EVAL_EVERY_MS)


def step(mmsi: int, state: TrackState | None, rows: list[dict]) -> StepResult:
    """Fait avancer l'état d'un navire. `rows` : nouvelles positions (n'importe quel ordre)."""
    if mmsi // 1_000_000 == AIRCRAFT_MID:
        return StepResult([], None)
    events = []
    for row in sorted(rows, key=lambda r: r["ts_ms"]):
        ts, lat, lon = int(row["ts_ms"]), float(row["lat"]), float(row["lon"])
        if state is None:
            state = _extend_window(TrackState(ts, lat, lon), row)
            continue
        if ts <= state.last_ts:
            continue                                  # doublon ou position en retard
        jump = _jump(mmsi, state, row)
        if jump:
            events.append(jump)
            state = TrackState(ts, lat, lon, alt_ts=state.last_ts, alt_lat=state.last_lat, alt_lon=state.last_lon)
        state = _extend_window(replace(state, last_ts=ts, last_lat=lat, last_lon=lon), row)
        if _window_due(state, ts):
            events.append({**_base_event("fenetre", mmsi, row), "win_ts": list(state.win_ts),
                           "win_lat": list(state.win_lat), "win_lon": list(state.win_lon),
                           "win_sog": list(state.win_sog)})
            state = replace(state, last_eval=ts)
    return StepResult(events, state)


# --------------------------------------------------------------------------- adaptateur Spark

_LONGS, _DOUBLES = T.ArrayType(T.LongType()), T.ArrayType(T.DoubleType())

STATE_SCHEMA = T.StructType([
    T.StructField("last_ts", T.LongType()), T.StructField("last_lat", T.DoubleType()),
    T.StructField("last_lon", T.DoubleType()), T.StructField("alt_ts", T.LongType()),
    T.StructField("alt_lat", T.DoubleType()), T.StructField("alt_lon", T.DoubleType()),
    T.StructField("last_eval", T.LongType()), T.StructField("win_ts", _LONGS),
    T.StructField("win_lat", _DOUBLES), T.StructField("win_lon", _DOUBLES), T.StructField("win_sog", _DOUBLES),
])

EVENT_SCHEMA = T.StructType([
    T.StructField("kind", T.StringType()), T.StructField("mmsi", T.LongType()),
    T.StructField("source", T.StringType()), T.StructField("ship_name", T.StringType()),
    T.StructField("flag", T.StringType()), T.StructField("ts_ms", T.LongType()),
    T.StructField("lat", T.DoubleType()), T.StructField("lon", T.DoubleType()),
    T.StructField("from_lat", T.DoubleType()), T.StructField("from_lon", T.DoubleType()),
    T.StructField("distance_nm", T.DoubleType()), T.StructField("speed_kn", T.DoubleType()),
    T.StructField("returned", T.BooleanType()), T.StructField("elapsed_s", T.DoubleType()),
    T.StructField("win_ts", _LONGS), T.StructField("win_lat", _DOUBLES),
    T.StructField("win_lon", _DOUBLES), T.StructField("win_sog", _DOUBLES),
])
EVENT_COLUMNS = EVENT_SCHEMA.fieldNames()
STATE_COLUMNS = STATE_SCHEMA.fieldNames()


def _load(values: tuple) -> TrackState:
    named = dict(zip(STATE_COLUMNS, values))
    return TrackState(**{k: tuple(v or ()) if k.startswith("win_") else v for k, v in named.items()})


def _dump(state: TrackState) -> tuple:
    return tuple(list(v) if isinstance(v, tuple) else v for v in (getattr(state, name) for name in STATE_COLUMNS))


def to_frame(events: list[dict]) -> pd.DataFrame:
    """Toutes les colonnes présentes, None explicite : laissé à lui-même, pandas met NaN à la place
    d'un tableau absent, et Spark échoue en voulant le convertir."""
    return pd.DataFrame({c: pd.Series([e.get(c) for e in events], dtype=object) for c in EVENT_COLUMNS})


def spark_handler(key: tuple, batches: Iterator[pd.DataFrame], group_state) -> Iterator[pd.DataFrame]:
    """Branche `step` sur GroupState (minuteur en temps d'événement, pour oublier les navires partis)."""
    if group_state.hasTimedOut:
        group_state.remove()
        return
    rows = list(rows_of(batches, INPUT_COLUMNS))
    result = step(int(key[0]), _load(group_state.get) if group_state.exists else None, rows)
    if result.state is None:
        return
    group_state.update(_dump(result.state))
    group_state.setTimeoutTimestamp(max(result.state.last_ts + STATE_TTL_MS, group_state.getCurrentWatermarkMs() + 1))
    if result.events:
        yield to_frame(result.events)
