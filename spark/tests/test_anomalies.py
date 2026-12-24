"""Détecteur [4] : sauts de position (règle) et fenêtres de trajectoire (caractéristiques)."""

import math

import pytest

from darkfleet_spark import anomalies, trajectory

T0 = 1_767_225_600_000
MMSI = 636000001


def row(minute, lat, lon, sog=12.0, nav=0, dist_port=20.0):
    return {"ts_ms": T0 + int(minute * 60_000), "lat": lat, "lon": lon, "sog": sog, "nav_status": nav,
            "dist_port_nm": dist_port, "source": "sim", "ship_name": "SIM", "flag": "Malte"}


def straight(minutes, start=0, lat=36.0, lon=-4.0, knots=12.0, **kw):
    """Route vers l'est à vitesse constante, une position par minute."""
    per_min = knots / 60 / 60 / math.cos(math.radians(lat))
    return [row(start + m, lat, lon + per_min * m, sog=knots, **kw) for m in range(minutes)]


def run(rows, mmsi=MMSI, state=None):
    return anomalies.step(mmsi, state, rows)


def jumps(result):
    return [e for e in result.events if e["kind"] == "saut"]


def windows(result):
    return [e for e in result.events if e["kind"] == "fenetre"]


# ------------------------------------------------------------------ règle : saut impossible

def test_normal_route_produces_no_jump():
    assert jumps(run(straight(60))) == []


def test_teleport_is_a_jump_with_speed_and_distance():
    event, = jumps(run([row(0, 36.0, -4.0), row(1, 36.0, -4.5)]))
    assert event["distance_nm"] == pytest.approx(24.3, abs=0.2)
    assert event["speed_kn"] == pytest.approx(1456, rel=0.02)
    assert (event["from_lat"], event["from_lon"]) == (36.0, -4.0)
    assert event["returned"] is False


def test_return_to_the_real_track_is_flagged_as_returned():
    rows = [row(0, 36.0, -4.0), row(1, 36.0, -4.5), row(2, 36.0, -4.5), row(15, 36.0, -3.95)]
    first, second = jumps(run(rows))
    assert (first["returned"], second["returned"]) == (False, True)


def test_small_offset_between_two_receivers_is_not_a_jump():
    """600 m en 5 s = 233 nœuds, mais c'est le bruit d'horodatage des récepteurs."""
    assert jumps(run([row(0, 36.0, -4.0), row(5 / 60, 36.0054, -4.0)])) == []


def test_fast_ferry_is_not_a_jump():
    assert jumps(run(straight(30, knots=42))) == []


def test_long_silence_with_plausible_speed_is_not_a_jump():
    assert jumps(run([row(0, 36.0, -4.0), row(120, 36.0, -4.5)])) == []


def test_search_and_rescue_aircraft_is_ignored():
    """MMSI 111xxxxxx : avion ou hélicoptère de secours, il vole à plus de 100 nœuds."""
    assert run([row(0, 36.0, -4.0), row(1, 36.0, -4.5)], mmsi=111224001).events == []


def test_jump_across_two_micro_batches():
    first = run([row(0, 36.0, -4.0)])
    assert len(jumps(run([row(1, 36.0, -4.5)], state=first.state))) == 1


def test_late_or_duplicate_position_is_ignored():
    first = run([row(5, 36.0, -4.0)])
    assert run([row(5, 36.0, -4.5), row(3, 36.0, -4.5)], state=first.state).events == []


# ------------------------------------------------------------------ fenêtres de trajectoire

def test_window_emitted_only_once_enough_history():
    assert windows(run(straight(20))) == []
    assert len(windows(run(straight(32)))) == 1


def test_one_window_every_five_minutes():
    assert len(windows(run(straight(61)))) == 7  # minutes 27, 32, 37… : voir EVAL_EVERY_MS


def test_same_windows_whatever_the_batch_split():
    rows = straight(61)
    whole = windows(run(rows))
    state, pieces = None, []
    for i in range(0, 61, 7):
        result = run(rows[i:i + 7], state=state)
        state, pieces = result.state, pieces + windows(result)
    assert pieces == whole


def test_jump_resets_the_window():
    """Sinon le saut serait aussi compté comme trajectoire anormale : deux alertes pour un fait."""
    rows = straight(20) + straight(20, start=20, lat=35.6, lon=-3.0)
    result = run(rows)
    assert len(jumps(result)) == 1 and windows(result) == []


def test_ship_near_port_or_at_anchor_has_no_window():
    assert windows(run(straight(60, dist_port=1.0))) == []
    assert windows(run(straight(60, nav=1))) == []


def test_state_size_is_bounded():
    state = run(straight(600)).state
    assert len(state.win_ts) <= 32


# ------------------------------------------------------------------ caractéristiques

def features(rows):
    values = trajectory.features([r["ts_ms"] for r in rows], [r["lat"] for r in rows],
                                 [r["lon"] for r in rows], [r["sog"] for r in rows])
    return dict(zip(trajectory.FEATURES, values))


def test_straight_route_features():
    f = features(straight(31))
    assert f["speed_mean"] == pytest.approx(12, abs=0.2)
    assert f["straightness"] == pytest.approx(1, abs=0.01)
    assert f["turn_mean"] < 1 and f["stop_share"] == 0 and f["sog_gap"] < 0.2


def test_circles_have_low_straightness_and_high_turn():
    rows = [row(m, 36 + 0.01 * math.sin(m / 2), -4 + 0.012 * math.cos(m / 2), sog=18) for m in range(31)]
    f = features(rows)
    assert f["straightness"] < 0.2 and f["turn_mean"] > 20


def test_speed_reported_but_not_moving_shows_in_sog_gap():
    assert features([row(m, 36.0, -4.0, sog=12) for m in range(31)])["sog_gap"] == pytest.approx(12, abs=0.1)


def test_missing_sog_is_tolerated():
    assert not any(math.isnan(v) for v in features(
        [{**r, "sog": float("nan")} for r in straight(31)]).values())


def test_swerve_separates_circles_at_sea_speed_from_slow_manoeuvres():
    def circle(radius_deg, sog):
        return features([row(m, 60 + radius_deg * math.sin(m / 2), 25 + 2 * radius_deg * math.cos(m / 2), sog=sog)
                         for m in range(31)])
    slow, fast = circle(0.0015, 3), circle(0.0078, 14)
    assert slow["turn_mean"] == pytest.approx(fast["turn_mean"], abs=1)
    assert fast["swerve"] > 4 * slow["swerve"]


def test_jump_and_window_in_the_same_batch_reach_spark(spark):
    """Régression (vue en direct) : pandas remplaçait les tableaux absents par NaN et le lot échouait."""
    rows = [row(0, 60.0, 24.0)] + straight(32, start=1, lat=60.0, lon=26.0)
    rows[5] = {**rows[5], "sog": None}
    events = run(rows).events
    assert {e["kind"] for e in events} == {"saut", "fenetre"}
    source = spark.createDataFrame([(1,)], "id int")
    back = source.groupBy("id").applyInPandas(
        lambda _key, _pdf: anomalies.to_frame(events), anomalies.EVENT_SCHEMA).collect()
    jump, window = sorted(back, key=lambda r: r["kind"], reverse=True)
    assert jump["win_ts"] is None and window["returned"] is None
    assert len(window["win_ts"]) == len(window["win_sog"]) >= anomalies.MIN_POINTS


def test_state_survives_the_round_trip_to_spark_types():
    state = run(straight(40)).state
    assert anomalies._load(anomalies._dump(state)) == state
