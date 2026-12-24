"""Tests de la préparation des fiches statiques (le SQL est vérifié de bout en bout)."""

import json

import pytest

from darkfleet_spark import registry

NOW_MS = 1_797_861_600_000


def static(**overrides):
    base = {
        "mmsi": 242123456, "ts_ms": NOW_MS, "ingest_ms": NOW_MS, "source": "sim", "name": "SIM A",
        "ship_type": 70, "imo": 9300001, "callsign": "CNAB1", "destination": "TANGER MED",
        "length_m": 180.0, "width_m": 30.0, "draught_m": 9.5,
    }
    base.update(overrides)
    return base


def prepare(spark, *messages):
    df = spark.createDataFrame([(json.dumps(m),) for m in messages], "value string")
    return {r["mmsi"]: r for r in registry.prepare(registry.parse_kafka(df)).collect()}


@pytest.mark.parametrize("code, category", [
    (30, "pêche"), (70, "cargo"), (79, "cargo"), (84, "pétrolier / citerne"), (60, "passagers"),
    (40, "grande vitesse"), (52, "remorquage / servitude"), (37, "plaisance / voile"),
    (35, "autorités / secours"), (99, "autre"), (0, "inconnu"), (None, "inconnu"),
])
def test_category(spark, code, category):
    assert prepare(spark, static(ship_type=code))[242123456]["category"] == category


def test_only_latest_static_per_vessel_is_kept(spark):
    rows = prepare(spark, static(name="ANCIEN"), static(name="RECENT", ts_ms=NOW_MS + 60_000),
                   static(mmsi=224000001, name="AUTRE"))
    assert len(rows) == 2
    assert rows[242123456]["name"] == "RECENT"


@pytest.mark.parametrize("field, value", [("length_m", 0.0), ("length_m", 1022.0), ("width_m", 126.0),
                                          ("draught_m", 25.5 * 10)])
def test_absurd_dimensions_become_null(spark, field, value):
    assert prepare(spark, static(**{field: value}))[242123456][field] is None


def test_plausible_dimensions_are_kept(spark):
    row = prepare(spark, static())[242123456]
    assert (row["length_m"], row["width_m"], row["draught_m"]) == (180.0, 30.0, 9.5)


def test_imo_must_have_seven_digits(spark):
    assert prepare(spark, static(imo=123))[242123456]["imo"] is None
    assert prepare(spark, static(imo=9300001))[242123456]["imo"] == 9300001


def test_mid_validity(spark):
    rows = prepare(spark, static(), static(mmsi=111222333), static(mmsi=987654321))
    assert rows[242123456]["mid_valid"] is True
    assert rows[111222333]["mid_valid"] is False   # MID 111 : hors de la plage des pays
    assert rows[987654321]["mid_valid"] is False   # MID 987


def test_invalid_mmsi_is_dropped(spark):
    assert prepare(spark, static(mmsi=12345)) == {}
