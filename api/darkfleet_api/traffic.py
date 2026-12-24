"""Trafic affiché sur la carte : dernière position de chaque navire et trajets autour d'un signal."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import BaseModel

from .circles import Circle, find_circle
from .signals import LATEST, SOURCE, DatabaseUnavailable

ACTIVE_MINUTES = 30                  # un navire est affiché s'il a émis dans la dernière demi-heure
TRACK_STEP_S = 20                    # un point au plus toutes les 20 s
MAX_TRACK_POINTS = 6000

VESSELS = """
SELECT DISTINCT ON (p.mmsi) p.mmsi, coalesce(p.ship_name, v.name) AS name, coalesce(v.category, 'inconnu') AS category,
       p.flag, p.lat, p.lon, p.sog, coalesce(p.heading, p.cog) AS course, p.nav_status, p.ts
FROM positions p LEFT JOIN vessels v ON v.mmsi = p.mmsi
WHERE p.source = %(source)s AND p.ts > %(latest)s - make_interval(mins => %(minutes)s)
ORDER BY p.mmsi, p.ts DESC"""

RECENT = """
SELECT count(*) AS positions FROM positions
WHERE source = %(source)s AND ts > %(latest)s - interval '1 hour'"""

TRACK = f"""
SELECT DISTINCT ON (mmsi, time_bucket('{TRACK_STEP_S} seconds', ts)) mmsi, ts, lat, lon
FROM positions
WHERE source = %(source)s AND mmsi = ANY(%(mmsi)s) AND ts BETWEEN %(start)s AND %(end)s
ORDER BY mmsi, time_bucket('{TRACK_STEP_S} seconds', ts), ts LIMIT {MAX_TRACK_POINTS}"""


class Vessel(BaseModel):
    mmsi: int
    name: str | None
    category: str
    flag: str | None
    lat: float
    lon: float
    sog: float | None
    course: float | None
    nav_status: int | None
    ts: datetime


class TrackPoint(BaseModel):
    ts: datetime
    lat: float
    lon: float


class Track(BaseModel):
    mmsi: int
    points: list[TrackPoint]
    circle: Circle | None = None     # fausses positions en cercle : signature d'un leurrage GPS


class TrafficRepository:
    def __init__(self, pool: ConnectionPool) -> None:
        self._pool = pool

    def vessels(self) -> tuple[datetime | None, int, list[dict[str, Any]]]:
        """(dernière position, positions reçues dans l'heure, dernier état de chaque navire)."""
        try:
            with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
                latest = cursor.execute(LATEST, {"source": SOURCE}).fetchone()["ts"]
                if latest is None:
                    return None, 0, []
                params = {"source": SOURCE, "latest": latest, "minutes": ACTIVE_MINUTES}
                recent = cursor.execute(RECENT, params).fetchone()["positions"]
                return latest, recent, cursor.execute(VESSELS, params).fetchall()
        except (psycopg.Error, PoolTimeout) as error:
            raise DatabaseUnavailable(str(error)) from error

    def tracks(self, mmsi: list[int], start: datetime, end: datetime) -> list[dict[str, Any]]:
        try:
            with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cursor:
                return cursor.execute(TRACK, {"source": SOURCE, "mmsi": mmsi, "start": start, "end": end}).fetchall()
        except (psycopg.Error, PoolTimeout) as error:
            raise DatabaseUnavailable(str(error)) from error


def to_tracks(rows: list[dict[str, Any]], mmsi: list[int]) -> list[Track]:
    """Un trajet par navire demandé, même vide."""
    return [to_track(m, [TrackPoint(**{k: r[k] for k in ("ts", "lat", "lon")}) for r in rows if r["mmsi"] == m]) for m in mmsi]


def to_track(mmsi: int, points: list[TrackPoint]) -> Track:
    return Track(mmsi=mmsi, points=points, circle=find_circle([(p.lat, p.lon) for p in points]))
