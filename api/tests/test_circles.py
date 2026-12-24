import math
import random

import pytest

from darkfleet_api.circles import find_circle

LAT, LON = 60.476, 27.955


def at(east_nm, north_nm):
    return LAT + north_nm / 60, LON + east_nm / 60 / math.cos(math.radians(LAT))


def ring(count, radius=2.9, noise=0.02, turn=2 * math.pi):
    rng = random.Random(1)
    return [at(*(f(turn * i / count) * (radius + rng.uniform(-noise, noise)) for f in (math.cos, math.sin))) for i in range(count)]


def test_false_circle_mixed_with_true_positions_is_measured():
    true_positions = [at(-3 + 0.01 * i, 4) for i in range(40)]
    circle = find_circle(ring(60) + true_positions)
    assert circle.radius_nm == pytest.approx(2.9, abs=0.05)
    assert (circle.lat, circle.lon) == (pytest.approx(LAT, abs=0.002), pytest.approx(LON, abs=0.004))
    assert 0.55 <= circle.share <= 0.65
    assert circle.mean_error_m < 60


@pytest.mark.parametrize("points", [
    [at(0.2 * i, 0.05 * i) for i in range(80)],                       # route presque droite
    ring(80, turn=math.pi),                                           # demi-tour, pas un cercle
    ring(80, radius=0.15, noise=0.01),                                # navire qui tourne autour de son ancre
    ring(10),                                                         # trop peu de positions
    [at(0, 0)] * 50,                                                  # navire immobile
    [],
])
def test_ordinary_tracks_are_not_circles(points):
    assert find_circle(points) is None


def test_random_positions_are_not_a_circle():
    rng = random.Random(3)
    assert find_circle([at(rng.uniform(-3, 3), rng.uniform(-3, 3)) for _ in range(200)]) is None


def test_result_is_repeatable():
    assert find_circle(ring(300)) == find_circle(ring(300))
