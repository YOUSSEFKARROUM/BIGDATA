"""Verdicts des anomalies, contre la vraie base (transaction annulée à la fin de chaque test)."""

import os

import pytest

from darkfleet_spark import anomaly_sink
from darkfleet_spark.sinks import DbConfig

pytestmark = pytest.mark.skipif(not os.environ.get("DB_PASSWORD"), reason="base requise (DB_PASSWORD)")

T0 = 1_767_225_600_000
SHIP = 999000601


@pytest.fixture
def conn():
    connection = DbConfig.from_env().connect()
    try:
        yield connection
    finally:
        connection.rollback()
        connection.close()


def jump(minute, mmsi=SHIP, returned=False, distance=12.0, lat=59.9):
    return {"kind": "saut", "mmsi": mmsi, "source": "test", "ts_ms": T0 + int(minute * 60_000), "lat": lat, "lon": 25.0,
            "from_lat": lat, "from_lon": 25.0, "distance_nm": distance, "speed_kn": 900.0, "returned": returned}


def window(minute, score=0.7):
    return {"kind": "fenetre", "mmsi": SHIP, "source": "test", "ts_ms": T0 + minute * 60_000, "lat": 59.9, "lon": 25.0,
            "score": score, "threshold": 0.6, "reason": f"motif {score}", "features": {"speed_mean": 12.0}}


def verdicts(conn, *events, mmsi=SHIP):
    anomaly_sink.write(conn, list(events))
    return [r[0] for r in conn.execute(
        "SELECT verdict FROM anomalies WHERE source = 'test' AND mmsi = %s ORDER BY start_ts", (mmsi,)).fetchall()]


def test_departure_and_return_make_one_episode(conn):
    assert verdicts(conn, jump(0), jump(15, returned=True)) == ["saut_position"]


def test_two_distant_jumps_are_two_episodes(conn):
    assert verdicts(conn, jump(0), jump(45)) == ["saut_position"] * 2


def test_isolated_wrong_point(conn):
    assert verdicts(conn, jump(0), jump(0.2, returned=True)) == ["point_aberrant"]


def test_alternating_tracks_mean_a_shared_mmsi(conn):
    assert verdicts(conn, jump(0), *(jump(m, returned=True) for m in range(1, 8))) == ["mmsi_partage"]


def test_scattered_positions_are_not_a_shared_mmsi(conn):
    assert verdicts(conn, *(jump(m, distance=3.0) for m in range(5))) == ["positions_incoherentes"]


def test_several_ships_jumping_together_suggest_jamming(conn):
    assert verdicts(conn, jump(0), jump(3, mmsi=SHIP + 1), jump(5, mmsi=SHIP + 2)) == ["brouillage_gps_probable"]


def test_ships_jumping_far_away_do_not_count(conn):
    assert verdicts(conn, jump(0), jump(3, mmsi=SHIP + 1, lat=59.2), jump(5, mmsi=SHIP + 2, lat=59.2)) == ["saut_position"]


def test_one_unusual_window_is_only_to_watch(conn):
    assert verdicts(conn, window(0)) == ["a_surveiller"]


def test_repeated_windows_keep_the_strongest_reason(conn):
    assert verdicts(conn, window(0, 0.65), window(5, 0.8)) == ["trajectoire_anormale"]
    row = conn.execute("SELECT max_score, reason FROM anomalies WHERE source = 'test'").fetchone()
    assert row == (0.8, "motif 0.8")


def test_replayed_batch_creates_no_duplicate(conn):
    assert verdicts(conn, jump(0), jump(15)) == verdicts(conn, jump(0), jump(15))
    assert conn.execute("SELECT events FROM anomalies WHERE source = 'test'").fetchall() == [(2,)]
