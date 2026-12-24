"""Tests du simulateur de trafic : réalisme minimal et défauts injectés."""

import math
import random

from darkfleet import simulator as sim
from darkfleet.ais_parser import parse_message

ZONE = (59.0, 22.5, 60.8, 30.3)
MAX_REALISTIC_KNOTS = 40


def knots_between(a, b, dt_s):
    dy = (b[0] - a[0]) * 111_320
    dx = (b[1] - a[1]) * 111_320 * math.cos(math.radians(a[0]))
    return math.hypot(dx, dy) / dt_s / (1852 / 3600)


def test_fleet_starts_inside_the_zone():
    fleet = sim.make_fleet(200, random.Random(1))
    assert len(fleet) == 200
    for ship in fleet:
        assert ZONE[0] <= ship.lat <= ZONE[2] and ZONE[1] <= ship.lon <= ZONE[3], ship


def test_no_ship_teleports_over_six_hours():
    """Régression : un cargo en fin de trajet ne doit pas « sauter » avec le même MMSI."""
    rng = random.Random(7)
    fleet = sim.make_fleet(60, rng)
    dt = 10.0
    last = {ship.mmsi: (ship.lat, ship.lon) for ship in fleet}
    renamed = 0
    for _ in range(int(6 * 3600 / dt)):
        for ship in fleet:
            before = ship.mmsi
            sim._advance(ship, dt, rng)
            if ship.mmsi != before:
                renamed += 1
            elif ship.mmsi in last:
                speed = knots_between(last[ship.mmsi], (ship.lat, ship.lon), dt)
                assert speed < MAX_REALISTIC_KNOTS, (ship.name, speed)
            last[ship.mmsi] = (ship.lat, ship.lon)
    assert renamed > 0  # des cargos ont bien quitté la zone et ont été remplacés


def test_messages_have_the_digitraffic_format():
    rng = random.Random(3)
    ship = sim.make_fleet(1, rng)[0]
    parsed = parse_message(*sim.position_message(ship, 1_797_861_600.5, rng, fault_rate=0.0), 0, "sim")
    assert parsed.value["mmsi"] == ship.mmsi
    assert parsed.value["source"] == "sim"
    assert parsed.value["ts_ms"] == 1_797_861_600_000
    card = parse_message(*sim.static_message(ship, 1_797_861_600.5), 0, "sim")
    assert (card.value["name"], card.value["length_m"], card.value["ts_ms"]) == (ship.name, 150, 1_797_861_600_500)


def test_faults_are_injected():
    rng = random.Random(5)
    ship = sim.make_fleet(1, rng)[0]
    messages = [sim.position_message(ship, 1_797_861_600.0, rng, fault_rate=1.0) for _ in range(300)]
    values = [parse_message(topic, body, 0, "sim").value for topic, body in messages]
    assert any(v["heading"] == 511 for v in values)
    assert any(v["sog"] == 102.3 for v in values)
    assert any((v["lat"], v["lon"]) == (0.0, 0.0) for v in values)
    assert any(v["mmsi"] < 100_000_000 for v in values)


def test_shadow_ships_rotate_identity_but_keep_their_mmsi():
    rng = random.Random(11)
    fleet = sim.make_fleet(100, rng, shadow_share=0.5)
    shadow = next(s for s in fleet if s.shadow)
    first = sim.static_message(shadow, 1_797_861_600.0)
    sim.rotate_identity(shadow)
    second = sim.static_message(shadow, 1_797_861_960.0)
    assert first[0] == second[0]                     # même MMSI (topic)
    assert first[1]["name"] != second[1]["name"] and first[1]["callSign"] != second[1]["callSign"]
    assert second[1]["type"] == 80
    sim.rotate_identity(shadow)
    assert shadow.name.count("/") == 1  # le suffixe est remplacé, pas empilé


def test_no_shadow_ship_by_default():
    assert not any(s.shadow for s in sim.make_fleet(100, random.Random(2)))


def test_transit_ships_never_vanish_at_sea():
    """Chaque voie commence et finit hors zone ou dans un port : la sortie ne ressemble pas à une coupure."""
    for route in (sim.WESTBOUND, sim.EASTBOUND):
        for lat, lon in (route[0], route[-1]):
            in_port = sim._bearing_and_distance(lat, lon, *sim.PRIMORSK)[1] < 1852
            assert in_port or not (ZONE[1] <= lon <= ZONE[3])


def test_dark_episodes_only_for_ships_underway_and_not_on_last_leg():
    rng = random.Random(4)
    fleet = sim.make_fleet(80, rng)
    went_dark = [s for s in fleet if sim.maybe_go_dark(s, 1000.0, 3600.0, rng, dark_rate_per_hour=1.0)]
    assert went_dark and all(s.behaviour == "transit" for s in went_dark)
    for ship in went_dark:
        assert sim.DARK_MIN_S <= ship.dark_until - 1000.0 <= sim.DARK_MAX_S
        assert ship.target < len(ship.route) - 1
        # déjà en coupure : pas de nouvelle coupure
        assert not sim.maybe_go_dark(ship, 1001.0, 3600.0, rng, dark_rate_per_hour=1.0)


def test_no_dark_episode_when_rate_is_zero():
    rng = random.Random(4)
    assert not any(sim.maybe_go_dark(s, 0.0, 3600.0, rng, 0.0) for s in sim.make_fleet(80, rng))

def test_rendezvous_pair_meets_side_by_side_far_from_ports_then_leaves():
    rng = random.Random(9)
    (pair,) = sim.make_rendezvous_pairs(1, rng, first_index=60)
    assert pair.a.mmsi != pair.b.mmsi and pair.a.ship_type == pair.b.ship_type == 80
    events, t, start_t = [], 0.0, None
    while "end" not in events and t < 4 * 3600:
        event = sim.advance_pair(pair, 10.0, rng, dark_share=0.0)
        if event:
            events.append(event)
        if event == "start":
            start_t = t
            gap_m = sim._bearing_and_distance(pair.a.lat, pair.a.lon, pair.b.lat, pair.b.lon)[1]
            assert gap_m < 926                       # moins de 0,5 NM
            assert pair.a.sog < 3 and pair.b.sog < 3
        t += 10.0
    assert events == ["start", "end"]
    assert sim.MEET_MIN_S <= t - start_t <= sim.MEET_MAX_S + 20
    assert pair.phase == "approach" and pair.a.sog == sim.RENDEZVOUS_SPEED_KN


def test_meeting_points_are_far_from_ports_and_inside_the_zone():
    ports = [(59.82, 22.97), (59.35, 24.05), (59.50, 24.96), (60.016, 23.915), (59.52, 26.54), (60.30, 25.55)]
    places = [sim.meeting_place(index, point) for index in range(8) for point in sim.MEETING_POINTS]
    for lat, lon in places:
        assert ZONE[0] < lat < ZONE[2] and ZONE[1] < lon < ZONE[3]
        for plat, plon in ports:
            assert sim._bearing_and_distance(lat, lon, plat, plon)[1] > 10 * 1852, (lat, lon, plat, plon)


def test_dark_share_one_marks_every_transfer_dark():
    rng = random.Random(1)
    (pair,) = sim.make_rendezvous_pairs(1, rng, first_index=0)
    while sim.advance_pair(pair, 10.0, rng, dark_share=1.0) != "start":
        pass
    assert pair.dark_b

def test_two_pairs_never_share_a_meeting_place():
    """Sinon des navires de paires différentes se côtoient sans être dans la vérité terrain."""
    pairs = sim.make_rendezvous_pairs(8, random.Random(3), first_index=0)
    places = [[sim.meeting_place(p.index, m) for m in sim.MEETING_POINTS] for p in pairs]
    flat = [place for group in places for place in group]
    for i, a in enumerate(flat):
        for b in flat[i + 1:]:
            assert sim._bearing_and_distance(*a, *b)[1] > 2 * 1852