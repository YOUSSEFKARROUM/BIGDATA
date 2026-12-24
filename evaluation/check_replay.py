"""Compare les sauts de position enregistrés par le streaming au calcul hors ligne sur la même base.

Le calcul hors ligne relit toutes les positions triées par date : c'est la référence. Un écart
signale une perte d'ordre ou de positions entre Kafka et les détecteurs.
    docker compose --profile tools run --rm -T -e DB_PASSWORD -e DB_NAME=darkfleet_replay \
        -v ./evaluation:/evaluation:ro spark-tools /evaluation/check_replay.py
"""

from __future__ import annotations

import sys
from itertools import groupby

sys.path.insert(0, "/opt/app")

from darkfleet_spark import anomalies  # noqa: E402
from darkfleet_spark.sinks import DbConfig  # noqa: E402

COLUMNS = ["mmsi", "ts_ms", "source", "ship_name", "flag", "lat", "lon", "sog", "nav_status", "dist_port_nm"]
POSITIONS = """SELECT mmsi, (extract(epoch FROM ts) * 1000)::bigint, source, ship_name, flag, lat, lon, sog,
                      nav_status, dist_port_nm FROM positions ORDER BY mmsi, ts"""
JUMPS = "SELECT mmsi, (extract(epoch FROM ts) * 1000)::bigint FROM anomaly_events WHERE kind = 'saut'"


def expected_jumps(rows: list[tuple]) -> set[tuple[int, int]]:
    records = (dict(zip(COLUMNS, row)) for row in rows)
    return {(mmsi, event["ts_ms"])
            for mmsi, ship in groupby(records, key=lambda r: r["mmsi"])
            for event in anomalies.step(mmsi, None, list(ship)).events if event["kind"] == "saut"}


def main() -> None:
    db = DbConfig.from_env()
    with db.connect() as conn:
        rows = conn.execute(POSITIONS).fetchall()
        found = {(int(mmsi), int(ts)) for mmsi, ts in conn.execute(JUMPS)}
    expected = expected_jumps(rows)
    sys.stdout.write(f"{db.name} : {len(rows)} positions, {len(expected)} sauts attendus, {len(found)} enregistrés, "
                     f"{len(found & expected)} communs, {len(found - expected)} en trop, "
                     f"{len(expected - found)} manquants\n")


if __name__ == "__main__":
    main()
