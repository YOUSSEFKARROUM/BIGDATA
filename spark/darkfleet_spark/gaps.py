"""Détecteur [2] : coupures de balise AIS (« navires sombres »).

Un état par navire (MMSI) est maintenu par Spark (applyInPandasWithState) :
- à chaque position, on vérifie le silence depuis la précédente ;
- un minuteur en temps d'événement se déclenche si le navire se tait plus de GAP_MINUTES.

Deux événements possibles, fusionnés en une seule ligne par coupure dans la table `gaps` :
- « disparition » : le minuteur a expiré, le navire ne s'est pas encore manifesté ;
- « reapparition » : le navire émet de nouveau ; on connaît la durée, la distance parcourue
  en silence et la vitesse implicite.

Seuls les navires *en route* (ou immobiles en pleine mer), *loin d'un port* et *hors mouillage* sont
retenus : un navire à quai qui coupe son AIS n'a rien de suspect. Un navire à moins de EDGE_NM
du bord de la zone suivie est sorti de la zone : ce n'est pas une coupure non plus.

La logique est écrite en Python pur (fonction `step`) pour être testée sans Spark ; l'adaptateur
`spark_handler` la branche sur applyInPandasWithState.
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, replace
from typing import Callable, Iterator

import pandas as pd
from pyspark.sql import types as T

from .cleaning import Zone
from .groups import rows_of

GAP_MINUTES = float(os.environ.get("GAP_MINUTES", "15"))
GAP_MS = int(GAP_MINUTES * 60_000)
STATE_TTL_MS = 24 * 3600 * 1000          # au-delà, on oublie le navire (état borné)
MIN_SOG_KN = 1.0                         # en route
PORT_EXCLUSION_NM = 2.0                  # trop près d'un port : silence probablement normal
OFFSHORE_NM = 10.0                       # au-delà, même un navire immobile est surveillé
STATIONARY_NAV_STATUS = {1, 5}           # 1 = au mouillage, 5 = amarré
EDGE_NM = 5.0                            # près du bord : le navire sort de la zone
EARTH_RADIUS_NM = 3440.065

INPUT_COLUMNS = ["mmsi", "ts_ms", "source", "ship_name", "flag", "lat", "lon", "sog",
                 "nav_status", "nearest_port", "dist_port_nm"]


@dataclass(frozen=True)
class VesselState:
    last_ts_ms: int
    lat: float
    lon: float
    sog: float | None
    nav_status: int | None
    port: str | None
    dist_port_nm: float | None
    source: str
    ship_name: str | None
    flag: str | None
    alerted: bool = False                # une « disparition » a déjà été émise

    def eligible(self, zone: Zone | None = None) -> bool:
        """Le navire était-il dans une situation où se taire est anormal ?"""
        underway = self.sog is not None and self.sog > MIN_SOG_KN
        # Immobile en pleine mer, loin de tout abri : un transbordement en cours, par exemple.
        offshore = self.dist_port_nm is not None and self.dist_port_nm >= OFFSHORE_NM
        return (
            (underway or offshore)
            and self.nav_status not in STATIONARY_NAV_STATUS
            and (self.dist_port_nm is None or self.dist_port_nm >= PORT_EXCLUSION_NM)
            and (zone is None or distance_to_edge_nm(self.lat, self.lon, zone) >= EDGE_NM)
        )


def distance_to_edge_nm(lat: float, lon: float, zone: Zone) -> float:
    """Distance au bord le plus proche de la zone suivie (négative si en dehors)."""
    nm_per_deg_lon = 60 * math.cos(math.radians(lat))
    return min((lat - zone.lat_min) * 60, (zone.lat_max - lat) * 60,
               (lon - zone.lon_min) * nm_per_deg_lon, (zone.lon_max - lon) * nm_per_deg_lon)


def haversine_nm(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_NM * math.asin(math.sqrt(a))


def _event(kind: str, mmsi: int, start: VesselState, row: dict | None = None) -> dict:
    event = {
        "event_type": kind, "mmsi": mmsi, "source": start.source, "ship_name": start.ship_name,
        "flag": start.flag, "start_ts_ms": start.last_ts_ms, "start_lat": start.lat,
        "start_lon": start.lon, "start_sog": start.sog, "start_port": start.port,
        "start_dist_port_nm": start.dist_port_nm, "end_ts_ms": None, "end_lat": None,
        "end_lon": None, "duration_s": None, "distance_nm": None, "implied_speed_kn": None,
    }
    if row is not None:
        duration_s = (row["ts_ms"] - start.last_ts_ms) / 1000
        distance = haversine_nm(start.lat, start.lon, row["lat"], row["lon"])
        event.update(
            end_ts_ms=int(row["ts_ms"]), end_lat=float(row["lat"]), end_lon=float(row["lon"]),
            duration_s=duration_s, distance_nm=round(distance, 3),
            implied_speed_kn=round(distance / (duration_s / 3600), 2) if duration_s > 0 else None,
        )
    return event


def _state_from(row: dict) -> VesselState:
    def clean(value):
        return None if value is None or (isinstance(value, float) and math.isnan(value)) else value

    nav = clean(row.get("nav_status"))
    return VesselState(
        last_ts_ms=int(row["ts_ms"]), lat=float(row["lat"]), lon=float(row["lon"]),
        sog=clean(row.get("sog")), nav_status=None if nav is None else int(nav),
        port=clean(row.get("nearest_port")), dist_port_nm=clean(row.get("dist_port_nm")),
        source=row.get("source") or "live", ship_name=clean(row.get("ship_name")),
        flag=clean(row.get("flag")),
    )


@dataclass(frozen=True)
class StepResult:
    events: list[dict]
    state: VesselState | None            # None : supprimer l'état
    timeout_ms: int | None


def step(mmsi: int, state: VesselState | None, rows: list[dict], timed_out: bool,
         watermark_ms: int, zone: Zone | None = None) -> StepResult:
    """Fait avancer l'état d'un navire. `rows` : nouvelles positions (n'importe quel ordre)."""
    if timed_out:
        if state is None:
            return StepResult([], None, None)
        if state.alerted or not state.eligible(zone):
            return StepResult([], None, None)        # rien de suspect, ou TTL atteint : on oublie
        alerted = replace(state, alerted=True)       # on garde l'état pour apparier la réapparition
        return StepResult([_event("disparition", mmsi, state)], alerted,
                          max(state.last_ts_ms + STATE_TTL_MS, watermark_ms + 1))

    events = []
    for row in sorted(rows, key=lambda r: r["ts_ms"]):
        if state is not None and row["ts_ms"] <= state.last_ts_ms:
            continue                                  # doublon ou position en retard
        if state is not None and row["ts_ms"] - state.last_ts_ms >= GAP_MS and state.eligible(zone):
            events.append(_event("reapparition", mmsi, state, row))
        state = _state_from(row)
    if state is None:
        return StepResult(events, None, None)
    return StepResult(events, state, max(state.last_ts_ms + GAP_MS, watermark_ms + 1))


# --------------------------------------------------------------------------- adaptateur Spark

STATE_SCHEMA = T.StructType([
    T.StructField("last_ts_ms", T.LongType()), T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()), T.StructField("sog", T.DoubleType()),
    T.StructField("nav_status", T.IntegerType()), T.StructField("port", T.StringType()),
    T.StructField("dist_port_nm", T.DoubleType()), T.StructField("source", T.StringType()),
    T.StructField("ship_name", T.StringType()), T.StructField("flag", T.StringType()),
    T.StructField("alerted", T.BooleanType()),
])

EVENT_SCHEMA = T.StructType([
    T.StructField("event_type", T.StringType()), T.StructField("mmsi", T.LongType()),
    T.StructField("source", T.StringType()), T.StructField("ship_name", T.StringType()),
    T.StructField("flag", T.StringType()), T.StructField("start_ts_ms", T.LongType()),
    T.StructField("start_lat", T.DoubleType()), T.StructField("start_lon", T.DoubleType()),
    T.StructField("start_sog", T.DoubleType()), T.StructField("start_port", T.StringType()),
    T.StructField("start_dist_port_nm", T.DoubleType()), T.StructField("end_ts_ms", T.LongType()),
    T.StructField("end_lat", T.DoubleType()), T.StructField("end_lon", T.DoubleType()),
    T.StructField("duration_s", T.DoubleType()), T.StructField("distance_nm", T.DoubleType()),
    T.StructField("implied_speed_kn", T.DoubleType()),
])
EVENT_COLUMNS = EVENT_SCHEMA.fieldNames()
STATE_COLUMNS = STATE_SCHEMA.fieldNames()


Handler = Callable[[tuple, Iterator[pd.DataFrame], object], Iterator[pd.DataFrame]]


def make_handler(zone: Zone | None) -> Handler:
    def handler(key: tuple, batches: Iterator[pd.DataFrame], group_state) -> Iterator[pd.DataFrame]:
        return spark_handler(key, batches, group_state, zone)
    return handler


def spark_handler(key: tuple, batches: Iterator[pd.DataFrame], group_state,
                  zone: Zone | None = None) -> Iterator[pd.DataFrame]:
    """Branche `step` sur GroupState (applyInPandasWithState, minuteur en temps d'événement)."""
    mmsi = int(key[0])
    state = VesselState(*group_state.get) if group_state.exists else None
    rows = [] if group_state.hasTimedOut else list(rows_of(batches, INPUT_COLUMNS))
    result = step(mmsi, state, rows, group_state.hasTimedOut, group_state.getCurrentWatermarkMs(), zone)
    if result.state is None:
        group_state.remove()
    else:
        group_state.update(tuple(getattr(result.state, name) for name in STATE_COLUMNS))
        group_state.setTimeoutTimestamp(result.timeout_ms)
    if result.events:
        yield pd.DataFrame(result.events, columns=EVENT_COLUMNS)
