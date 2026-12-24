"""Tests d'intégration du SQL du registre, contre la vraie base TimescaleDB.

Chaque test s'exécute dans une transaction annulée à la fin : la base n'est pas modifiée.
Ignorés si DB_PASSWORD n'est pas défini (voir README pour la commande de lancement).
"""

import os
from datetime import datetime, timedelta, timezone

import pytest

psycopg = pytest.importorskip("psycopg")

from darkfleet_spark import registry  # noqa: E402
from darkfleet_spark.sinks import DbConfig  # noqa: E402

pytestmark = pytest.mark.skipif(not os.environ.get("DB_PASSWORD"), reason="base non configurée")

MMSI = 999_000_001  # MID 999 : jamais utilisé par un vrai navire
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def conn():
    connection = DbConfig.from_env().connect()
    connection.autocommit = False
    try:
        connection.execute("TRUNCATE vessels_staging")
        yield connection
    finally:
        connection.rollback()
        connection.close()


def stage(conn, minutes, name="NAVIRE A", ship_type=80, callsign="CALL1", imo=9300001, category=None):
    conn.execute("TRUNCATE vessels_staging")
    conn.execute(
        """INSERT INTO vessels_staging (mmsi, source, name, ship_type, category, imo, callsign,
               destination, mid, mid_valid, static_ts, batch_id)
           VALUES (%s, 'test', %s, %s, %s, %s, %s, 'X', 999, false, %s, 0)""",
        (MMSI, name, ship_type, category or "pétrolier / citerne", imo, callsign,
         T0 + timedelta(minutes=minutes)),
    )
    return registry.merge(conn)


def vessel(conn):
    return conn.execute(
        "SELECT name, ship_type, callsign, identity_changes, last_static_ts FROM vessels WHERE mmsi = %s",
        (MMSI,),
    ).fetchone()


def changes(conn):
    return conn.execute(
        "SELECT field, old_value, new_value FROM vessel_identity_changes WHERE mmsi = %s ORDER BY field",
        (MMSI,),
    ).fetchall()


def test_new_vessel_is_inserted_without_change(conn):
    assert stage(conn, 0) == (1, 0)
    assert vessel(conn)[:4] == ("NAVIRE A", 80, "CALL1", 0)


def test_identity_change_is_recorded_and_counted_once(conn):
    stage(conn, 0)
    upserted, n = stage(conn, 6, name="NAVIRE B", callsign="CALL2")
    assert (upserted, n) == (1, 2)
    assert changes(conn) == [("callsign", "CALL1", "CALL2"), ("name", "NAVIRE A", "NAVIRE B")]
    assert vessel(conn)[3] == 1  # un événement, même si deux champs ont changé


def test_missing_value_does_not_erase_nor_count_as_change(conn):
    """Classe B : le nom et le type arrivent dans deux messages séparés."""
    stage(conn, 0)
    stage(conn, 6, name=None, ship_type=None)
    assert vessel(conn)[:4] == ("NAVIRE A", 80, "CALL1", 0)
    assert changes(conn) == []


def test_older_static_is_ignored(conn):
    stage(conn, 10)
    assert stage(conn, 5, name="ANCIEN NOM") == (0, 0)  # message en retard
    assert vessel(conn)[0] == "NAVIRE A"
    assert changes(conn) == []


def test_reprocessing_the_same_batch_is_idempotent(conn):
    stage(conn, 0)
    stage(conn, 6, name="NAVIRE B")
    assert stage(conn, 6, name="NAVIRE B") == (0, 0)
    assert len(changes(conn)) == 1
    assert vessel(conn)[3] == 1
