"""Tests de l'API des signaux (sans base : les lignes SQL sont simulées)."""

from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from darkfleet_api import signals
from darkfleet_api.main import create_app

START = datetime(2026, 12, 22, 16, 29, 33, tzinfo=timezone.utc)
END = datetime(2026, 12, 22, 19, 11, 34, tzinfo=timezone.utc)

GAP = {"mmsi": 1, "ship_name": "NAVIRE TEST", "flag": "Panama", "verdict": "suspecte", "start_ts": START, "end_ts": None,
       "ongoing": True, "lat": 59.9, "lon": 25.1, "start_sog": 11.24, "local_coverage": 0.913, "distance_nm": None, "minutes": 155.2, "listened_min": 24, "neighbors_heard": 7, "port": "Hanko", "dist_port_nm": 12.3}
ENCOUNTER = {"id": 5, "name_a": "A TEST", "name_b": None, "mmsi_a": 10, "mmsi_b": 20, "verdict": "transbordement_suspect",
             "start_ts": START, "end_ts": END, "ongoing": False, "lat": 59.8, "lon": 26.0, "minutes": 162.0,
             "distance_m": 35.2, "dist_port_nm": 17.0, "dark_involved": False,
             "category_a": "cargo", "category_b": None, "max_sog": 0.31}
ANOMALY = {"mmsi": 3, "ship_name": None, "kind": "saut", "verdict": "positions_incoherentes", "start_ts": START,
           "end_ts": END, "lat": 60.6, "lon": 28.6, "minutes": 162.0, "events": 52, "max_distance_nm": 8.2,
           "max_speed_kn": 900.0, "reason": None, "category": None, "max_score": None, "threshold": None}


class FakeRepository:
    def __init__(self, latest=END, broken=False):
        self.latest, self.broken, self.asked = latest, broken, None

    def fetch(self, hours):
        if self.broken:
            raise signals.DatabaseUnavailable("mot de passe et hôte : ne doivent jamais sortir")
        self.asked = hours
        return signals.Rows(self.latest, [GAP], [ENCOUNTER], [ANOMALY])


class FakeTraffic:
    asked = None

    def vessels(self):
        return END, 1234, [{"mmsi": 1, "name": None, "category": "cargo", "flag": "Malte", "lat": 60.0, "lon": 25.0,
                            "sog": 9.5, "course": 80, "nav_status": 0, "ts": END}]

    def tracks(self, mmsi, start, end):
        return [{"mmsi": 1, "ts": START, "lat": 60.0, "lon": 25.0}]


def client(repository):
    return TestClient(create_app(repository, FakeTraffic()))


def test_envelope_and_one_signal_per_row():
    body = client(FakeRepository()).get("/api/signals").json()
    assert body["success"] is True and body["error"] is None
    assert body["meta"]["total"] == 3
    assert body["meta"]["last_position_at"] == "2026-12-22T19:11:34Z"
    assert {s["type"] for s in body["data"]} == {"coupure", "rencontre", "position"}


def test_most_recent_signal_first_and_ongoing_gap_uses_its_start():
    data = client(FakeRepository()).get("/api/signals").json()["data"]
    assert data[-1]["type"] == "coupure"


def test_ship_without_name_is_shown_by_its_mmsi():
    data = {s["type"]: s for s in client(FakeRepository()).get("/api/signals").json()["data"]}
    assert data["rencontre"]["ships"] == ["A TEST", "MMSI 20"]
    assert data["position"]["ships"] == ["MMSI 3"]


def test_numbers_are_rounded_and_ids_are_unique():
    data = client(FakeRepository()).get("/api/signals").json()["data"]
    encounter = next(s for s in data if s["type"] == "rencontre")
    assert encounter["facts"]["distance_m"] == 35 and encounter["facts"]["minutes"] == 162
    assert len({s["id"] for s in data}) == 3


@pytest.mark.parametrize("hours", [0, 169, "abc"])
def test_period_is_validated(hours):
    assert client(FakeRepository()).get(f"/api/signals?hours={hours}").status_code == 422


def test_period_is_passed_to_the_database():
    repository = FakeRepository()
    client(repository).get("/api/signals?hours=6")
    assert repository.asked == 6


def test_database_down_gives_a_clear_message_without_details():
    response = client(FakeRepository(broken=True)).get("/api/signals")
    assert response.status_code == 503
    assert response.json() == {"success": False, "data": None, "error": "La base de données ne répond pas.", "meta": None}


def test_empty_database():
    repository = FakeRepository()
    repository.fetch = lambda hours: signals.Rows(None, [], [], [])
    body = client(repository).get("/api/signals").json()
    assert body["data"] == [] and body["meta"]["last_position_at"] is None


@pytest.mark.parametrize("minutes, listened, interrupted", [(155.2, 24, True), (41.6, 40, False), (41.6, 44, False)])
def test_silence_only_counts_while_we_were_listening(minutes, listened, interrupted):
    """Régression : collecte arrêtée 2 h, la page annonçait « muette depuis 2 h 35 »."""
    facts = signals.to_signals(signals.Rows(END, [{**GAP, "minutes": minutes, "listened_min": listened}], [], []))[0].facts
    assert facts["minutes"] == round(min(minutes, listened))
    assert facts["listening_interrupted"] is interrupted


def test_signals_carry_the_identifiers_needed_to_draw_the_tracks():
    data = {s["type"]: s for s in client(FakeRepository()).get("/api/signals").json()["data"]}
    assert data["rencontre"]["mmsi"] == [10, 20] and data["coupure"]["mmsi"] == [1]
    assert data["coupure"]["facts"]["coverage_pct"] == 91


def test_vessels_and_delay():
    body = client(FakeRepository()).get("/api/vessels").json()
    assert body["meta"]["total"] == 1 and body["meta"]["positions_last_hour"] == 1234
    assert body["meta"]["delay_s"] >= 0


def test_tracks_return_one_entry_per_ship_even_without_points():
    period = "start=2026-12-22T16:00:00Z&end=2026-12-22T18:00:00Z"
    body = client(FakeRepository()).get(f"/api/tracks?mmsi=1&mmsi=2&{period}").json()
    assert [(t["mmsi"], len(t["points"])) for t in body["data"]] == [(1, 1), (2, 0)]


@pytest.mark.parametrize("query", [
    "mmsi=1&start=2026-12-22T18:00:00Z&end=2026-12-22T16:00:00Z",      # à l'envers
    "mmsi=1&start=2026-12-01T00:00:00Z&end=2026-12-22T00:00:00Z",      # trop long
    "mmsi=1&mmsi=2&mmsi=3&start=2026-12-22T16:00:00Z&end=2026-12-22T18:00:00Z",
    "start=2026-12-22T16:00:00Z&end=2026-12-22T18:00:00Z",
    "mmsi=1&start=2026-12-22T16:00:00&end=2026-12-22T18:00:00",        # sans fuseau
])
def test_track_requests_are_validated(query):
    assert client(FakeRepository()).get(f"/api/tracks?{query}").status_code == 422
