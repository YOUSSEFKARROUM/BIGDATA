"""Signaux à montrer : coupures suspectes, transbordements suspects, positions anormales.

Seuls les verdicts retenus par les détecteurs sont lus. Les verdicts faibles (panne de réception,
navires de service, un seul point aberrant…) restent dans Grafana.
La période se compte depuis la dernière position reçue, pas depuis l'heure actuelle : la page reste
utilisable quand la collecte est arrêtée.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, Protocol

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import BaseModel

SOURCE = "live"                      # jamais les données simulées ou rejouées
MAX_PER_TYPE = 100
LISTEN_BUCKET_MIN = 2                # le flux « arrive » si une position au moins est reçue dans la tranche
LISTENING_TOLERANCE_MIN = 2 * LISTEN_BUCKET_MIN

LATEST = "SELECT max(ts) AS ts FROM positions WHERE source = %(source)s"

GAPS = f"""
WITH kept AS (
    SELECT * FROM gaps
    WHERE source = %(source)s AND verdict = 'suspecte'
      AND start_ts > %(latest)s - make_interval(hours => %(hours)s)
    ORDER BY start_ts DESC LIMIT %(limit)s
), listening AS MATERIALIZED (
    SELECT DISTINCT time_bucket('{LISTEN_BUCKET_MIN} minutes', ts) AS bucket FROM positions
    WHERE source = %(source)s AND ts >= (SELECT min(start_ts) FROM kept)
)
SELECT mmsi, ship_name, flag, verdict, start_ts, end_ts, status = 'en_cours' AS ongoing,
       (SELECT count(*) * {LISTEN_BUCKET_MIN} FROM listening
         WHERE bucket BETWEEN start_ts AND coalesce(end_ts, 'infinity')) AS listened_min,
       start_lat AS lat, start_lon AS lon, start_sog, local_coverage, distance_nm, neighbors_heard, start_port AS port, start_dist_port_nm AS dist_port_nm,
       coalesce(duration_s, extract(epoch FROM %(latest)s - start_ts)) / 60 AS minutes
FROM kept ORDER BY start_ts DESC"""

ENCOUNTERS = """
SELECT id, mmsi_a, mmsi_b, name_a, name_b, verdict, start_ts, end_ts, status = 'en_cours' AS ongoing, lat, lon,
       extract(epoch FROM end_ts - start_ts) / 60 AS minutes, min_dist_nm * 1852 AS distance_m, dist_port_nm, dark_involved,
       category_a, category_b, max_sog
FROM encounters
WHERE source = %(source)s AND verdict IN ('transbordement_suspect', 'transbordement_sombre')
  AND end_ts > %(latest)s - make_interval(hours => %(hours)s)
ORDER BY end_ts DESC LIMIT %(limit)s"""

ANOMALIES = """
SELECT a.mmsi, coalesce(a.ship_name, v.name) AS ship_name, a.kind, a.verdict, a.start_ts, a.end_ts, a.lat, a.lon,
       extract(epoch FROM a.end_ts - a.start_ts) / 60 AS minutes, a.events, a.max_distance_nm, a.max_speed_kn, a.reason,
       v.category, a.max_score, (SELECT max(threshold) FROM anomaly_events e WHERE e.mmsi = a.mmsi AND e.kind = 'fenetre'
         AND e.source = a.source AND e.ts BETWEEN a.start_ts AND a.end_ts) AS threshold
FROM anomalies a LEFT JOIN vessels v ON v.mmsi = a.mmsi
WHERE a.source = %(source)s AND a.verdict NOT IN ('a_surveiller', 'point_aberrant')
  AND a.end_ts > %(latest)s - make_interval(hours => %(hours)s)
ORDER BY a.end_ts DESC LIMIT %(limit)s"""


class DatabaseUnavailable(Exception):
    """La base ne répond pas (détail dans les journaux, jamais dans la réponse)."""


@dataclass(frozen=True)
class Rows:
    latest: datetime | None
    gaps: list[dict[str, Any]]
    encounters: list[dict[str, Any]]
    anomalies: list[dict[str, Any]]


class Repository(Protocol):
    def fetch(self, hours: int) -> Rows: ...


class SignalRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    def fetch(self, hours: int) -> Rows:
        try:
            with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
                latest = cursor.execute(LATEST, {"source": SOURCE}).fetchone()["ts"]
                if latest is None:
                    return Rows(None, [], [], [])
                params = {"source": SOURCE, "latest": latest, "hours": hours, "limit": MAX_PER_TYPE}
                gaps, encounters, anomalies = (
                    cursor.execute(query, params).fetchall() for query in (GAPS, ENCOUNTERS, ANOMALIES))
                return Rows(latest, gaps, encounters, anomalies)
        except (psycopg.Error, PoolTimeout) as error:
            raise DatabaseUnavailable(str(error)) from error


class Signal(BaseModel):
    id: str
    type: Literal["coupure", "rencontre", "position"]
    verdict: str
    ships: list[str]
    mmsi: list[int]
    started_at: datetime
    ended_at: datetime | None
    ongoing: bool
    lat: float
    lon: float
    facts: dict[str, int | float | str | bool | None]


def _name(name: str | None, mmsi: int) -> str:
    return name or f"MMSI {mmsi}"


def _round(value: Any, digits: int | None = None) -> Any:
    return None if value is None else round(float(value), digits)


def _from_gap(row: dict[str, Any]) -> Signal:
    return Signal(
        id=f"coupure-{row['mmsi']}-{int(row['start_ts'].timestamp())}", type="coupure", verdict=row["verdict"],
        ships=[_name(row["ship_name"], row["mmsi"])], mmsi=[row["mmsi"]], started_at=row["start_ts"], ended_at=row["end_ts"],
        ongoing=row["ongoing"], lat=row["lat"], lon=row["lon"],
        # Un silence ne compte que pendant que le flux arrivait.
        facts={"minutes": _round(min(row["minutes"], row["listened_min"])),
               "listening_interrupted": row["minutes"] - row["listened_min"] > LISTENING_TOLERANCE_MIN,
               "neighbors_heard": row["neighbors_heard"], "start_sog": _round(row["start_sog"], 1),
               "coverage_pct": None if row["local_coverage"] is None else round(row["local_coverage"] * 100),
               "distance_nm": _round(row["distance_nm"], 1), "port": row["port"],
               "dist_port_nm": _round(row["dist_port_nm"], 1)})


def _from_encounter(row: dict[str, Any]) -> Signal:
    return Signal(
        id=f"rencontre-{row['id']}", type="rencontre", verdict=row["verdict"],
        ships=[_name(row["name_a"], row["mmsi_a"]), _name(row["name_b"], row["mmsi_b"])],
        mmsi=[row["mmsi_a"], row["mmsi_b"]],
        started_at=row["start_ts"], ended_at=row["end_ts"], ongoing=row["ongoing"], lat=row["lat"], lon=row["lon"],
        facts={"minutes": _round(row["minutes"]), "distance_m": _round(row["distance_m"]),
               "dist_port_nm": _round(row["dist_port_nm"], 1), "dark_involved": row["dark_involved"],
               "category_a": row["category_a"], "category_b": row["category_b"], "max_sog": _round(row["max_sog"], 1)})


def _from_anomaly(row: dict[str, Any]) -> Signal:
    return Signal(
        id=f"position-{row['mmsi']}-{row['kind']}-{int(row['start_ts'].timestamp())}", type="position",
        verdict=row["verdict"], ships=[_name(row["ship_name"], row["mmsi"])], mmsi=[row["mmsi"]], started_at=row["start_ts"],
        ended_at=row["end_ts"], ongoing=False, lat=row["lat"], lon=row["lon"],
        facts={"minutes": _round(row["minutes"]), "events": row["events"],
               "max_distance_nm": _round(row["max_distance_nm"], 1), "max_speed_kn": _round(row["max_speed_kn"]),
               "reason": row["reason"], "category": row["category"],
               "score": _round(row["max_score"], 2), "threshold": _round(row["threshold"], 2)})


def to_signals(rows: Rows) -> list[Signal]:
    """Tous les signaux, le plus récent en premier."""
    signals = [*map(_from_gap, rows.gaps), *map(_from_encounter, rows.encounters), *map(_from_anomaly, rows.anomalies)]
    return sorted(signals, key=lambda s: s.ended_at or s.started_at, reverse=True)
