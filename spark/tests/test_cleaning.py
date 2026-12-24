"""Tests des règles de nettoyage et d'enrichissement (Spark en mode local)."""

import json

import h3
import pytest

from darkfleet_spark import cleaning, geo

ZONE = cleaning.Zone(59.0, 22.5, 60.8, 30.3)
NOW_MS = 1_797_861_600_000


def message(**overrides):
    base = {
        "mmsi": 242123456, "ts_ms": NOW_MS, "ingest_ms": NOW_MS + 1_000, "source": "sim",
        "ais_class": "A", "lat": 59.90, "lon": 25.50, "sog": 12.0, "cog": 90.0, "heading": 88,
        "nav_status": 0, "position_accuracy": True, "ship_name": "SIM TEST",
    }
    base.update(overrides)
    return base


def kafka_df(spark, messages):
    rows = [(json.dumps(m) if isinstance(m, dict) else m,) for m in messages]
    return spark.createDataFrame(rows, "value string")


def annotate(spark, *messages):
    return cleaning.annotate(cleaning.parse_kafka(kafka_df(spark, messages)), ZONE)


def reason_of(spark, msg):
    return annotate(spark, msg).first()["reject_reason"]


class TestRejectRules:
    def test_valid_message_has_no_reason(self, spark):
        assert reason_of(spark, message()) is None

    @pytest.mark.parametrize("mmsi", [12345, 1_000_000_000, None])
    def test_bad_mmsi(self, spark, mmsi):
        assert reason_of(spark, message(mmsi=mmsi)) == "bad_mmsi"

    @pytest.mark.parametrize("lat, lon", [(0.0, 0.0), (91.0, 25.5), (59.9, 181.0), (None, 25.5)])
    def test_bad_position(self, spark, lat, lon):
        assert reason_of(spark, message(lat=lat, lon=lon)) == "bad_position"

    def test_out_of_zone(self, spark):
        assert reason_of(spark, message(lat=38.9)) == "out_of_zone"

    def test_zone_margin_is_tolerated(self, spark):
        assert reason_of(spark, message(lat=60.85)) is None

    def test_future_timestamp(self, spark):
        assert reason_of(spark, message(ts_ms=NOW_MS + 10 * 60_000, ingest_ms=NOW_MS)) == "bad_time"

    def test_stale_timestamp(self, spark):
        assert reason_of(spark, message(ts_ms=NOW_MS - 7 * 3_600_000, ingest_ms=NOW_MS)) == "bad_time"

    def test_unreadable_json_is_rejected(self, spark):
        assert reason_of(spark, "pas du json") == "bad_mmsi"

    def test_first_reason_wins(self, spark):
        assert reason_of(spark, message(mmsi=1, lat=0.0, lon=0.0)) == "bad_mmsi"


class TestSentinels:
    def test_sentinels_become_null(self, spark):
        row = annotate(spark, message(sog=102.3, heading=511, cog=360.0, nav_status=15)).first()
        assert (row["sog"], row["heading"], row["cog"], row["nav_status"]) == (None, None, None, None)
        assert row["sog_na"] and row["heading_na"] and row["cog_na"]
        assert row["reject_reason"] is None  # une valeur manquante n'invalide pas la position

    def test_normal_values_are_kept(self, spark):
        row = annotate(spark, message()).first()
        assert (row["sog"], row["heading"], row["cog"], row["nav_status"]) == (12.0, 88, 90.0, 0)


class TestQualityCounts:
    def test_counts_by_reason(self, spark):
        df = annotate(spark, message(), message(mmsi=1), message(lat=0.0, lon=0.0),
                      message(lat=39.0), message(sog=102.3, heading=511))
        counts = cleaning.quality_counts(df)
        assert counts == {
            "received": 5, "bad_mmsi": 1, "bad_position": 1, "out_of_zone": 1, "bad_time": 0,
            "sog_unavailable": 1, "heading_unavailable": 1, "cog_unavailable": 0,
        }

    def test_sentinels_on_rejected_rows_are_not_counted(self, spark):
        counts = cleaning.quality_counts(annotate(spark, message(mmsi=1, sog=102.3)))
        assert counts["sog_unavailable"] == 0


class TestEnrich:
    def enrich(self, spark, *messages):
        df = annotate(spark, *messages)
        return cleaning.enrich(df.filter("reject_reason IS NULL")).collect()

    def test_columns_and_values(self, spark):
        row = self.enrich(spark, message(lat=60.340, lon=28.710))[0]
        assert row["mid"] == 242
        assert row["flag"] == "Maroc"
        assert row["nearest_port"] == "Primorsk"
        assert row["dist_port_nm"] == pytest.approx(0.0, abs=0.01)
        assert row["h3_r9"] == h3.latlng_to_cell(60.340, 28.710, 9)
        assert row["h3_r7"] == h3.latlng_to_cell(60.340, 28.710, 7)
        assert list(row.asDict()) == cleaning.OUTPUT_COLUMNS

    def test_haversine_in_nautical_miles(self, spark):
        # 1 minute d'arc de latitude = 1 mille nautique : 0,5° = 30 NM
        from pyspark.sql import functions as F
        df = spark.createDataFrame([(60.340, 28.710)], "lat double, lon double")
        dist = df.select(geo.haversine_nm(F.col("lat"), F.col("lon"), 60.840, 28.710).alias("d")).first()["d"]
        assert dist == pytest.approx(30.0, abs=0.05)

    def test_nearest_port_is_the_closest_one(self, spark):
        # 0,5° au sud de Primorsk, Oust-Louga nord est plus proche (≈ 9 NM) que Primorsk (30 NM)
        row = self.enrich(spark, message(lat=59.840, lon=28.710))[0]
        assert row["nearest_port"] == "Oust-Louga nord"
        assert row["dist_port_nm"] < 30.0

    def test_unknown_mid_is_other(self, spark):
        assert self.enrich(spark, message(mmsi=999123456))[0]["flag"] == "Autre"

    def test_duplicates_in_batch_are_removed(self, spark):
        assert len(self.enrich(spark, message(), message(), message(ts_ms=NOW_MS + 10_000))) == 2

    def test_ports_list_is_consistent(self):
        assert len({name for name, _, _ in geo.PORTS}) == len(geo.PORTS)


@pytest.fixture
def several_tasks(spark):
    """Plusieurs tâches après regroupement, comme sur le cluster (la session de test n'en a qu'une)."""
    wanted = {"spark.sql.shuffle.partitions": "4", "spark.sql.adaptive.enabled": "false"}
    before = {name: spark.conf.get(name) for name in wanted}
    for name, value in wanted.items():
        spark.conf.set(name, value)
    yield
    for name, value in before.items():
        spark.conf.set(name, value)


def test_positions_of_a_ship_are_published_in_chronological_order(spark, several_tasks):
    """Régression (test de charge x400) : ordre perdu dans un gros lot, 50 faux sauts de position."""
    from pyspark.sql import functions as F

    from darkfleet_spark import sinks

    ships, minutes = 40, 60
    messages = [message(mmsi=230_000_001 + ship, ts_ms=NOW_MS + 60_000 * minute, ingest_ms=NOW_MS + 60_000 * minutes)
                for minute in reversed(range(minutes)) for ship in range(ships)]
    clean = cleaning.enrich(annotate(spark, *messages).filter("reject_reason IS NULL"))
    published = (sinks.kafka_records(clean.withColumn("processed_ts", F.current_timestamp()))
                 .select("key", F.get_json_object("value", "$.ts").alias("ts"), F.spark_partition_id().alias("task")))
    seen = {}
    for row in published.collect():                    # collect garde l'ordre à l'intérieur d'une tâche
        seen.setdefault(row["key"], []).append((row["task"], row["ts"]))
    assert len(seen) == ships and all(len(v) == minutes for v in seen.values())
    assert all(len({task for task, _ in v}) == 1 for v in seen.values())
    assert all(v == sorted(v) for v in seen.values())
