"""Tests de la logique d'état du détecteur de coupures (Python pur, sans Spark)."""

from dataclasses import fields

import pytest

from darkfleet_spark import gaps
from darkfleet_spark.cleaning import Zone
from darkfleet_spark.gaps import VesselState, step

MMSI = 242000001
T0 = 1_797_861_600_000
MIN = 60_000


def row(t_min, lat=35.95, lon=-5.0, sog=12.0, nav=0, dist=8.0, port="Tanger Med"):
    return {"mmsi": MMSI, "ts_ms": T0 + int(t_min * MIN), "source": "sim", "ship_name": "SIM X",
            "flag": "Maroc", "lat": lat, "lon": lon, "sog": sog, "nav_status": nav,
            "nearest_port": port, "dist_port_nm": dist}


def feed(*rows, state=None, watermark=0):
    return step(MMSI, state, list(rows), timed_out=False, watermark_ms=watermark)


def timeout(state, watermark):
    return step(MMSI, state, [], timed_out=True, watermark_ms=watermark)


class TestRegularTraffic:
    def test_first_position_creates_state_and_timer(self):
        result = feed(row(0))
        assert result.events == []
        assert result.state.last_ts_ms == T0
        assert result.timeout_ms == T0 + gaps.GAP_MS

    def test_short_silence_is_not_a_gap(self):
        result = feed(row(0), row(gaps.GAP_MINUTES - 1))
        assert result.events == []

    def test_out_of_order_and_duplicate_positions_are_ignored(self):
        first = feed(row(10))
        result = feed(row(5), row(10), state=first.state)
        assert result.events == []
        assert result.state.last_ts_ms == T0 + 10 * MIN

    def test_timer_is_never_set_in_the_past(self):
        result = feed(row(0), watermark=T0 + 60 * MIN)
        assert result.timeout_ms == T0 + 60 * MIN + 1


class TestReappearance:
    def test_gap_while_underway_far_from_port(self):
        result = feed(row(0, lat=35.90, lon=-5.00), row(40, lat=36.00, lon=-5.00))
        (event,) = result.events
        assert event["event_type"] == "reapparition"
        assert event["duration_s"] == 40 * 60
        assert event["distance_nm"] == pytest.approx(6.0, abs=0.05)     # 0,1° de latitude
        assert event["implied_speed_kn"] == pytest.approx(9.0, abs=0.1)

    @pytest.mark.parametrize("kwargs", [
        {"sog": 0.3},                   # à l'arrêt
        {"sog": None},                  # vitesse inconnue
        {"nav": 1},                     # au mouillage
        {"nav": 5},                     # amarré
        {"dist": 1.0},                  # trop près d'un port
    ])
    def test_silence_in_normal_situation_is_ignored(self, kwargs):
        assert feed(row(0, **kwargs), row(60)).events == []

    def test_drifting_far_offshore_is_watched(self):
        """Transbordement : immobile, mais à 25 NM de tout abri."""
        assert len(feed(row(0, sog=0.3, dist=25.0), row(60)).events) == 1

    def test_anchored_offshore_is_still_ignored(self):
        assert feed(row(0, sog=0.1, nav=1, dist=25.0), row(60)).events == []


class TestDisappearance:
    def test_timeout_emits_disappearance_once_and_keeps_state(self):
        state = feed(row(0)).state
        result = timeout(state, watermark=T0 + gaps.GAP_MS + 1)
        (event,) = result.events
        assert event["event_type"] == "disparition"
        assert event["end_ts_ms"] is None
        assert result.state.alerted
        assert result.timeout_ms == T0 + gaps.STATE_TTL_MS
        # second minuteur (TTL) : on oublie le navire sans nouvelle alerte
        assert timeout(result.state, watermark=T0 + gaps.STATE_TTL_MS + 1) == gaps.StepResult([], None, None)

    def test_reappearance_after_disappearance_closes_the_gap(self):
        alerted = timeout(feed(row(0)).state, watermark=T0 + gaps.GAP_MS + 1).state
        result = feed(row(50, lat=36.0), state=alerted)
        assert [e["event_type"] for e in result.events] == ["reapparition"]
        assert result.events[0]["start_ts_ms"] == T0       # même coupure : même clé (mmsi, début)
        assert not result.state.alerted

    def test_timeout_for_stationary_vessel_forgets_it(self):
        state = feed(row(0, sog=0.0)).state
        assert timeout(state, watermark=T0 + gaps.GAP_MS + 1) == gaps.StepResult([], None, None)


def test_state_round_trips_through_spark_tuple():
    state = VesselState(T0, 35.9, -5.0, 12.0, 0, "Tarifa", 4.2, "sim", "SIM", "Maroc", True)
    assert VesselState(*tuple(getattr(state, name) for name in gaps.STATE_COLUMNS)) == state
    assert [f.name for f in fields(state)] == gaps.STATE_COLUMNS          # même ordre : l'état est relu par position


class TestZoneEdge:
    ZONE = Zone(35.0, -7.0, 36.6, -2.0)

    def test_vessel_leaving_the_zone_is_not_a_gap(self):
        state = feed(row(0, lat=35.90, lon=-7.03)).state      # déjà au-delà du bord ouest
        assert step(MMSI, state, [], True, T0 + gaps.GAP_MS + 1, self.ZONE).events == []
        state = feed(row(0, lat=35.90, lon=-6.95)).state      # à 2,4 NM du bord
        assert step(MMSI, state, [], True, T0 + gaps.GAP_MS + 1, self.ZONE).events == []

    def test_vessel_well_inside_the_zone_is_checked(self):
        state = feed(row(0, lat=35.90, lon=-5.50)).state
        assert len(step(MMSI, state, [], True, T0 + gaps.GAP_MS + 1, self.ZONE).events) == 1

    def test_distance_to_edge(self):
        assert gaps.distance_to_edge_nm(35.5, -4.5, self.ZONE) == pytest.approx(30.0)
        assert gaps.distance_to_edge_nm(35.9, -7.1, self.ZONE) < 0