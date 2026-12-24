"""Tests de la jointure spatio-temporelle des rencontres (en batch : même logique qu'en flux)."""

from datetime import datetime, timedelta

import h3
import pytest

from darkfleet_spark import encounters as enc

T0 = datetime(2026, 1, 1, 12, 0)
LAT, LON = 35.85, -4.30          # mer d'Alboran, loin des ports
NM_IN_DEG_LAT = 1 / 60


def pos(mmsi, minutes=0, lat=LAT, lon=LON, sog=0.3, dist_port=30.0, source="sim", nav=0):
    return (mmsi, T0 + timedelta(minutes=minutes), source, lat, lon, sog,
            h3.latlng_to_cell(lat, lon, 7), f"SIM {mmsi}", "Malte", dist_port, nav)


COLUMNS = ["mmsi", "ts", "source", "lat", "lon", "sog", "h3_r7", "ship_name", "flag", "dist_port_nm", "nav_status"]


def pairs(spark, *rows):
    df = spark.createDataFrame(list(rows), COLUMNS)
    return enc.proximity_pairs(enc.slow_positions(df)).collect()


def test_two_slow_ships_side_by_side_form_one_ordered_pair(spark):
    result = pairs(spark, pos(300000002), pos(300000001, lat=LAT + 0.2 * NM_IN_DEG_LAT))
    (row,) = result
    assert (row.mmsi_a, row.mmsi_b) == (300000001, 300000002)
    assert row.dist_nm == pytest.approx(0.2, abs=0.01)


@pytest.mark.parametrize("other", [
    pos(300000002, lat=LAT + 0.8 * NM_IN_DEG_LAT),   # trop loin
    pos(300000002, minutes=5),                        # pas au même moment
    pos(300000002, sog=9.0),                          # en route
    pos(300000002, dist_port=1.0),                    # au port
    pos(300000002, source="live"),                    # autre source
], ids=["far", "later", "fast", "in_port", "other_source"])
def test_no_pair(spark, other):
    assert pairs(spark, pos(300000001), other) == []


def test_pair_across_adjacent_h3_cells_is_found(spark):
    """Deux navires à 0,3 NM, de part et d'autre d'une frontière de cellule H3."""
    cell = h3.latlng_to_cell(LAT, LON, 7)
    lon = LON
    while h3.latlng_to_cell(LAT, lon, 7) == cell:
        lon += 0.0005
    west, east = lon - 0.003, lon + 0.003         # ≈ 0,3 NM d'écart
    assert h3.latlng_to_cell(LAT, west, 7) != h3.latlng_to_cell(LAT, east, 7)
    (row,) = pairs(spark, pos(300000001, lon=west), pos(300000002, lon=east))
    assert row.dist_nm < enc.MAX_DIST_NM


def test_ships_at_anchor_near_a_port_are_ignored_but_not_offshore(spark):
    """Régression : deux navires au mouillage de Gibraltar allaient devenir « suspects »."""
    def anchored(dist_port):
        return [pos(m, dist_port=dist_port, nav=1) for m in (300000001, 300000002)]
    assert pairs(spark, *anchored(3.5)) == []
    assert len(pairs(spark, *anchored(25.0))) == 1


def test_ship_is_never_paired_with_itself(spark):
    assert pairs(spark, pos(300000001), pos(300000001, minutes=1)) == []


def test_summarize_keeps_first_last_and_min_distance(spark):
    rows = [pos(300000001, m) for m in (0, 3, 6)] + [
        pos(300000002, m, lat=LAT + d * NM_IN_DEG_LAT) for m, d in ((0, 0.3), (3, 0.1), (6, 0.2))
    ]
    df = spark.createDataFrame(rows, COLUMNS)
    (row,) = enc.summarize(enc.proximity_pairs(enc.slow_positions(df))).collect()
    assert row.first_ts == T0 and row.last_ts == T0 + timedelta(minutes=6)
    assert row.min_dist_nm == pytest.approx(0.1, abs=0.01)


def test_summarize_splits_two_meetings_of_the_same_pair_in_one_batch(spark):
    """Régression : un lot de rattrapage couvre des heures ; deux rencontres ne doivent pas fusionner."""
    minutes = (0, 3, 6, 120, 123)
    df = spark.createDataFrame([pos(m, t) for m in (300000001, 300000002) for t in minutes], COLUMNS)
    rows = enc.summarize(enc.proximity_pairs(enc.slow_positions(df))).orderBy("first_ts").collect()
    assert [(r.first_ts, r.last_ts) for r in rows] == [
        (T0, T0 + timedelta(minutes=6)), (T0 + timedelta(minutes=120), T0 + timedelta(minutes=123))]