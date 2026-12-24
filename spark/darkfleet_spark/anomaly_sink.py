"""Écriture des anomalies (sauts et fenêtres au-dessus du seuil) dans `anomaly_events`.

Clé (mmsi, kind, ts, source) et ON CONFLICT DO NOTHING : un lot retraité ne crée pas de doublon.
Les épisodes et les verdicts sont des vues SQL (db/init/06-anomalies.sql), toujours à jour.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone

from psycopg.types.json import Jsonb

COLUMNS = ("mmsi", "kind", "ts", "source", "ship_name", "flag", "lat", "lon", "from_lat", "from_lon", "distance_nm",
           "speed_kn", "elapsed_s", "returned", "score", "threshold", "reason", "features")

_INSERT = (f"INSERT INTO anomaly_events ({', '.join(COLUMNS)}) VALUES ({', '.join(['%s'] * len(COLUMNS))}) "
           "ON CONFLICT DO NOTHING")


def _value(event: dict, column: str):
    if column == "ts":
        return datetime.fromtimestamp(event["ts_ms"] / 1000, tz=timezone.utc)
    value = event.get(column)
    if column == "features":
        return None if value is None else Jsonb(value)
    return None if isinstance(value, float) and math.isnan(value) else value


def write(conn, events: list[dict]) -> int:
    """Insère les événements dans la transaction de l'appelant. Retourne le nombre envoyé."""
    if events:
        with conn.cursor() as cursor:
            cursor.executemany(_INSERT, [[_value(e, c) for c in COLUMNS] for e in events])
    return len(events)
