"""Tests des trajectoires anormales simulées (vérité terrain du détecteur [4])."""

import random

import pytest

from darkfleet import odd_behaviour as odd
from darkfleet import simulator as sim


def ship_with(kind, seed=1):
    rng = random.Random(seed)
    ship = next(s for s in sim.make_fleet(50, rng) if s.behaviour == "transit" and s.target < len(s.route) - 2)
    started = odd.maybe_start(ship, 0.0, 3600.0, rng, rate_per_hour=1.0, kinds=(kind,))
    assert started is ship.odd and started.kind == kind
    return ship, rng


def distance_nm(a, b):
    return sim._bearing_and_distance(*a, *b)[1] / 1852


def test_shifted_position_is_far_from_the_real_one():
    ship, _ = ship_with("decalage")
    assert 7.9 < distance_nm((ship.lat, ship.lon), odd.reported_position(ship)) < 15.1


def test_clone_alternates_between_two_distant_places():
    ship, _ = ship_with("clone")
    first, second, third = (odd.reported_position(ship) for _ in range(3))
    assert first == third and distance_nm(first, second) > 15


def test_frozen_position_while_the_ship_keeps_sailing():
    ship, rng = ship_with("fige")
    before = odd.reported_position(ship)
    for _ in range(60):
        sim._advance(ship, 10.0, rng)
    assert odd.reported_position(ship) == before and distance_nm(before, (ship.lat, ship.lon)) > 1


def test_circles_bring_the_ship_back():
    ship, rng = ship_with("cercles")
    start, farthest = (ship.lat, ship.lon), 0.0
    for _ in range(90):                                        # 15 min : un tour complet
        sim._advance(ship, 10.0, rng)
        farthest = max(farthest, distance_nm(start, (ship.lat, ship.lon)))
    assert farthest > 0.5 and distance_nm(start, (ship.lat, ship.lon)) < farthest / 2


def test_zigzag_changes_course_but_still_progresses():
    ship, rng = ship_with("zigzag")
    courses = set()
    for _ in range(72):
        sim._advance(ship, 10.0, rng)
        courses.add(round(ship.cog / 30))
    assert len(courses) >= 2


@pytest.mark.parametrize("kind", odd.KINDS)
def test_behaviour_stops_after_its_duration(kind):
    ship, _ = ship_with(kind)
    odd.stop_if_over(ship, ship.odd.until)
    assert ship.odd is None and odd.reported_position(ship) == (ship.lat, ship.lon)


def test_a_ship_never_has_two_scenarios_at_once():
    ship, rng = ship_with("zigzag")
    assert odd.maybe_start(ship, 1.0, 3600.0, rng, 1.0) is None
    assert not sim.maybe_go_dark(ship, 1.0, 3600.0, rng, dark_rate_per_hour=1.0)
