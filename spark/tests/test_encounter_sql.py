"""Tests d'intégration du regroupement des rencontres en épisodes, contre la vraie base.

Chaque test s'exécute dans une transaction annulée. Ignorés si DB_PASSWORD n'est pas défini.
"""

import os
from datetime import datetime, timedelta, timezone

import pytest

psycopg = pytest.importorskip("psycopg")

from darkfleet_spark import encounter_sink  # noqa: E402
from darkfleet_spark.sinks import DbConfig  # noqa: E402

pytestmark = pytest.mark.skipif(not os.environ.get("DB_PASSWORD"), reason="base non configurée")

# Relatif à maintenant : la clôture compare à la dernière position reçue de la source.
T0 = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=40)
A, B = 999_000_401, 999_000_402
MIN_MINUTES = 30.0


@pytest.fixture
def conn():
    connection = DbConfig.from_env().connect()
    connection.autocommit = False
    try:
        connection.execute("TRUNCATE encounters_staging")
        yield connection
    finally:
        connection.rollback()
        connection.close()


def batch(conn, first_min, last_min, a=A, b=B, dist=0.08):
    conn.execute("TRUNCATE encounters_staging")
    conn.execute(
        """INSERT INTO encounters_staging (mmsi_a, mmsi_b, source, first_ts, last_ts, min_dist_nm,
               lat, lon, max_sog, dist_port_nm, batch_id)
           VALUES (%s, %s, 'test', %s, %s, %s, 35.85, -4.30, 0.4, 30, 0)""",
        (a, b, T0 + timedelta(minutes=first_min), T0 + timedelta(minutes=last_min), dist),
    )
    return encounter_sink.merge(conn, MIN_MINUTES)


def clock(conn, minutes):
    """Dernière position reçue de la source 'test' (sert d'horloge à la clôture)."""
    ts = T0 + timedelta(minutes=minutes)
    conn.execute(
        """INSERT INTO positions (ts, mmsi, source, lat, lon, ingest_ts, processed_ts)
           VALUES (%s, 999000499, 'test', 35.0, -4.0, %s, %s)""", (ts, ts, ts))


def episodes(conn):
    return conn.execute(
        """SELECT extract(epoch FROM end_ts - start_ts) / 60, status, verdict, dark_involved
           FROM encounters WHERE source = 'test' ORDER BY start_ts""").fetchall()


def test_successive_observations_extend_one_episode_until_confirmed(conn):
    batch(conn, 0, 5)
    assert episodes(conn)[0][1:3] == ("en_cours", "rencontre_breve")
    for start in range(6, 40, 6):
        batch(conn, start, start + 5, dist=0.02 if start == 18 else 0.08)
    ((minutes, status, verdict, _),) = episodes(conn)
    assert (minutes, status, verdict) == (41, "en_cours", "transbordement_suspect")
    assert conn.execute("SELECT min_dist_nm FROM encounters WHERE source = 'test'").fetchone() == (0.02,)


def test_silence_longer_than_ten_minutes_closes_and_opens_a_new_episode(conn):
    batch(conn, 0, 5)
    clock(conn, 20)
    batch(conn, 30, 35)
    assert [e[1] for e in episodes(conn)] == ["terminee", "en_cours"]


def test_reprocessed_batch_is_idempotent(conn):
    batch(conn, 0, 40)
    batch(conn, 0, 40)
    ((minutes, *_),) = episodes(conn)
    assert minutes == 40


def test_two_fishing_vessels_are_a_fishing_pair(conn):
    for mmsi in (A, B):
        conn.execute(
            """INSERT INTO vessels (mmsi, source, category, mid, mid_valid, first_static_ts, last_static_ts)
               VALUES (%s, 'test', 'pêche', 999, false, %s, %s)""", (mmsi, T0, T0))
    batch(conn, 0, 60)
    assert episodes(conn)[0][2] == "peche_en_paire"


def test_short_meeting_then_one_ship_goes_dark_is_a_dark_transfer(conn):
    conn.execute(
        """INSERT INTO gaps (mmsi, start_ts, source, start_lat, start_lon, status, verdict)
           VALUES (%s, %s, 'test', 35.85, -4.30, 'en_cours', 'suspecte')""", (B, T0 + timedelta(minutes=10)))
    batch(conn, 0, 8)                     # rencontre brève, puis B se tait
    assert episodes(conn)[0][2:] == ("transbordement_sombre", True)


def test_outage_does_not_mark_the_meeting_dark(conn):
    conn.execute(
        """INSERT INTO gaps (mmsi, start_ts, source, start_lat, start_lon, status, verdict)
           VALUES (%s, %s, 'test', 35.85, -4.30, 'en_cours', 'panne_reception')""", (B, T0))
    batch(conn, 0, 40)
    assert episodes(conn)[0][2:] == ("transbordement_suspect", False)


def test_reprocessing_after_closure_does_not_duplicate(conn):
    batch(conn, 0, 5)
    clock(conn, 20)
    batch(conn, 0, 5)
    batch(conn, 0, 5)
    assert [e[1] for e in episodes(conn)] == ["terminee"]


@pytest.mark.parametrize("category", ["remorquage / servitude", "autorités / secours"])
def test_tug_or_pilot_alongside_is_a_normal_service_call(conn, category):
    """Régression (trafic réel du golfe de Finlande) : vedettes pilotes et remorqueurs côte à côte."""
    conn.execute(
        """INSERT INTO vessels (mmsi, source, category, mid, mid_valid, first_static_ts, last_static_ts)
           VALUES (%s, 'test', %s, 999, false, %s, %s)""", (B, category, T0, T0))
    batch(conn, 0, 60)
    assert episodes(conn)[0][2] == "navire_de_service"


def test_ships_anchored_half_a_mile_apart_are_only_neighbours(conn):
    """Régression (trafic réel) : dans les zones d'attente, les cargos ancrent à 500-900 m les uns des autres."""
    batch(conn, 0, 60, dist=0.4)
    assert episodes(conn)[0][2] == "navires_voisins"


def test_neighbours_that_come_alongside_become_a_transfer(conn):
    batch(conn, 0, 20, dist=0.4)
    batch(conn, 21, 60, dist=0.03)
    assert episodes(conn)[0][2] == "transbordement_suspect"
