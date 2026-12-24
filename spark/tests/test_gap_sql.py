"""Tests d'intégration de la qualification des coupures, contre la vraie base.

Chaque test s'exécute dans une transaction annulée : la base n'est pas modifiée.
Ignorés si DB_PASSWORD n'est pas défini.
"""

import os
from datetime import datetime, timedelta, timezone

import pytest

psycopg = pytest.importorskip("psycopg")

from darkfleet_spark import gap_sink  # noqa: E402
from darkfleet_spark.sinks import DbConfig  # noqa: E402

pytestmark = pytest.mark.skipif(not os.environ.get("DB_PASSWORD"), reason="base non configurée")

T0 = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
GAP_MIN = 15.0                   # flottant, comme gaps.GAP_MINUTES (régression make_interval)
SUSPECT = 999_000_100            # MID 999 : jamais utilisé par un vrai navire
LAT, LON = 35.95, -5.30


@pytest.fixture
def conn():
    connection = DbConfig.from_env().connect()
    connection.autocommit = False
    try:
        connection.execute("TRUNCATE gaps_staging")
        yield connection
    finally:
        connection.rollback()
        connection.close()


def position(conn, mmsi, minutes, lat=LAT, lon=LON, sog=None):
    ts = T0 + timedelta(minutes=minutes)
    conn.execute(
        """INSERT INTO positions (ts, mmsi, source, lat, lon, sog, ingest_ts, processed_ts)
           VALUES (%s, %s, 'test', %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
        (ts, mmsi, lat, lon, sog, ts, ts),
    )


def stage(conn, mmsi, start_min=0, end_min=None, lat=LAT, lon=LON, sog=12.0):
    end = None if end_min is None else T0 + timedelta(minutes=end_min)
    conn.execute(
        """INSERT INTO gaps_staging (event_type, mmsi, start_ts, source, start_lat, start_lon, start_sog,
               end_ts, end_lat, end_lon, duration_s, batch_id)
           VALUES (%s, %s, %s, 'test', %s, %s, %s, %s, %s, %s, %s, 0)""",
        ("disparition" if end is None else "reapparition", mmsi, T0 + timedelta(minutes=start_min),
         lat, lon, sog, end, None if end is None else lat, None if end is None else lon,
         None if end is None else (end_min - start_min) * 60),
    )


def gap(conn, mmsi):
    return conn.execute(
        "SELECT status, verdict, simultaneous, neighbors_heard FROM gaps WHERE mmsi = %s AND source = 'test'",
        (mmsi,),
    ).fetchone()


def neighbours_keep_talking(conn, n=4):
    for i in range(n):
        for minute in range(-8, int(GAP_MIN) + 1, 2):
            position(conn, 999_000_200 + i, minute, lat=LAT + 0.02 * i)


def test_silent_vessel_among_audible_neighbours_is_suspect(conn):
    neighbours_keep_talking(conn)
    stage(conn, SUSPECT)
    assert gap_sink.merge(conn, GAP_MIN) == {"suspecte": 1}
    status, verdict, simultaneous, heard = gap(conn, SUSPECT)
    assert (status, verdict, simultaneous) == ("en_cours", "suspecte", 1)
    assert heard == 4


def test_nobody_heard_nearby_means_unknown_coverage(conn):
    for minute in range(0, int(GAP_MIN) + 1, 2):
        position(conn, 999_000_300, minute, lat=LAT + 1.0)  # entendu, mais à 60 NM
    stage(conn, SUSPECT)
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[1] == "couverture_inconnue"


def test_many_vessels_silent_together_is_a_reception_outage(conn):
    neighbours_keep_talking(conn, n=2)
    for i in range(4):
        stage(conn, SUSPECT + i, start_min=i * 0.5, lat=LAT + 0.01 * i)
    assert gap_sink.merge(conn, GAP_MIN) == {"panne_reception": 4}


def test_outage_split_over_two_batches_is_requalified(conn):
    neighbours_keep_talking(conn, n=2)
    stage(conn, SUSPECT)
    assert gap_sink.merge(conn, GAP_MIN) == {"suspecte": 1}
    conn.execute("TRUNCATE gaps_staging")
    for i in (1, 2):
        stage(conn, SUSPECT + i, start_min=1)
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[1] == "panne_reception"


def test_reappearance_closes_the_gap_and_keeps_start(conn):
    neighbours_keep_talking(conn)
    stage(conn, SUSPECT)
    gap_sink.merge(conn, GAP_MIN)
    conn.execute("TRUNCATE gaps_staging")
    stage(conn, SUSPECT, end_min=40)
    gap_sink.merge(conn, GAP_MIN)
    status, verdict, *_ = gap(conn, SUSPECT)
    assert (status, verdict) == ("terminee", "suspecte")
    row = conn.execute("SELECT duration_s, closed_ts IS NOT NULL FROM gaps WHERE mmsi = %s", (SUSPECT,)).fetchone()
    assert row == (2400.0, True)


def test_disappearance_and_reappearance_in_same_batch_keep_the_complete_one(conn):
    stage(conn, SUSPECT)
    stage(conn, SUSPECT, end_min=30)
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[0] == "terminee"


def test_our_own_network_failure_is_not_a_dark_vessel(conn):
    """Régression (22/12, 16 h 16 à 16 h 26) : flux coupé, 5 navires déclarés suspects à tort."""
    for minute in range(-8, 6):
        position(conn, 999_000_200, minute)          # le flux s'arrête 5 min après la disparition
    stage(conn, SUSPECT)
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[1] == "panne_reception"


def test_vessel_still_silent_long_after_the_feed_returns_becomes_suspect(conn):
    for minute in range(-8, 6):
        position(conn, 999_000_200, minute)
    stage(conn, SUSPECT)
    gap_sink.merge(conn, GAP_MIN)
    for minute in range(20, 40):
        position(conn, 999_000_200, minute)
    conn.execute("TRUNCATE gaps_staging")
    stage(conn, SUSPECT + 1, start_min=22, lat=LAT + 2)   # un autre lot, ailleurs
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[1] == "suspecte"


def crossing(conn, mmsi, every_min):
    """Navire qui traverse la zone à 12 nœuds, reçu toutes les `every_min` minutes."""
    for minute in range(-120, -29, every_min):
        position(conn, mmsi, minute, sog=12.0)


def test_silence_in_a_radio_shadow_proves_nothing(conn):
    """Régression : entrée de Saint-Pétersbourg, tout navire en route y est perdu environ 30 min."""
    neighbours_keep_talking(conn)
    crossing(conn, 999_000_400, every_min=30)
    stage(conn, SUSPECT)
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[1] == "couverture_inconnue"


def test_silence_where_moving_ships_are_well_received_is_suspect(conn):
    neighbours_keep_talking(conn)
    crossing(conn, 999_000_400, every_min=1)
    stage(conn, SUSPECT)
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[1] == "suspecte"


def test_silence_of_a_stopped_vessel_is_a_weaker_signal(conn):
    """Régression : CS PRIDE et TAYMEN, immobiles dans une zone d'attente, déclarés suspects."""
    neighbours_keep_talking(conn)
    stage(conn, SUSPECT, sog=0.1)
    gap_sink.merge(conn, GAP_MIN)
    assert gap(conn, SUSPECT)[1] == "silence_a_l_arret"
