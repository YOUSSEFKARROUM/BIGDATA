"""Tests du replay : calendrier, décalage des dates, ordre et absence de doublons."""

import json
import threading
import time
from pathlib import Path

import pytest
from darkfleet import archiver
from darkfleet import replay_producer as rp
from darkfleet.config import TOPIC_POSITIONS, TOPIC_STATIC, ConfigError

T0 = 1_797_953_400_000                    # 2026-12-22, 15 h 30 UTC


def position(mmsi, second, source="live", delay_ms=40):
    ts = T0 + second * 1000
    row = {name: None for name in archiver.POSITION_SCHEMA.names}
    return {**row, "mmsi": mmsi, "ts_ms": ts, "ingest_ms": ts + delay_ms, "source": source, "lat": 59.9, "lon": 25.0}


def card(mmsi, second):
    row = {name: None for name in archiver.STATIC_SCHEMA.names}
    return {**row, "mmsi": mmsi, "ts_ms": T0 - 10**7, "ingest_ms": T0 + second * 1000, "source": "live", "name": "X"}


class FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value, on_delivery):
        self.messages.append((topic, key, json.loads(value), time.time()))

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout):
        return 0


@pytest.fixture
def archive(tmp_path: Path) -> Path:
    rows = [position(2, 30), position(1, 0), position(1, 20), position(9, 5, source="sim")]
    archiver.write_partitioned(tmp_path, TOPIC_POSITIONS, rows)
    archiver.write_partitioned(tmp_path, TOPIC_POSITIONS, [position(1, 20), position(3, 3600)])
    archiver.write_partitioned(tmp_path, TOPIC_STATIC, [card(1, -5), card(2, 25)])
    return tmp_path


def test_single_speed_divides_time():
    assert rp.wall_offset(100, rp.parse_plan("10")) == 10


def test_steps_follow_one_another():
    plan = rp.parse_plan("1x60, 10x60")
    assert rp.wall_offset(60, plan) == 60
    assert rp.wall_offset(160, plan) == 70
    assert rp.wall_offset(661, plan) is None          # après la fin du plan
    assert rp.recorded_span(plan) == 660


@pytest.mark.parametrize("text", ["", "abc", "0", "-5", "10x0", "10xz", "nan", "inf"])
def test_invalid_plan_is_refused(text):
    with pytest.raises(ConfigError):
        rp.parse_plan(text)


def test_messages_come_out_in_arrival_order_without_duplicates_or_simulated_ships(archive):
    out = [(topic, row["mmsi"], (row["ingest_ms"] - T0) // 1000) for topic, row in rp.merged(archive, T0)]
    assert out == [(TOPIC_STATIC, 1, -5), (TOPIC_POSITIONS, 1, 0), (TOPIC_POSITIONS, 1, 20),
                   (TOPIC_STATIC, 2, 25), (TOPIC_POSITIONS, 2, 30), (TOPIC_POSITIONS, 3, 3600)]


def replay(archive, plan, end_s):
    producer = FakeProducer()
    runner = rp.Replay(producer, {TOPIC_POSITIONS: "p", TOPIC_STATIC: "s"}, rp.parse_plan(plan), threading.Event())
    runner.run(rp.merged(archive, T0), T0, T0 + end_s * 1000 + 40)
    return producer.messages, runner


def test_dates_are_shifted_together_and_end_now(archive):
    messages, _ = replay(archive, "100", 30)
    tracks = [value for topic, _, value, _ in messages if topic == "p"]
    assert [b["ts_ms"] - a["ts_ms"] for a, b in zip(tracks, tracks[1:])] == [20_000, 10_000]
    assert tracks[-1]["ts_ms"] == pytest.approx(time.time() * 1000, abs=1500)
    assert {value["source"] for _, _, value, _ in messages} == {"replay"}


def test_speed_is_respected_and_counted(archive):
    messages, runner = replay(archive, "100", 30)
    sent = [at for topic, _, _, at in messages if topic == "p"]
    assert sent[-1] - sent[0] == pytest.approx(0.3, abs=0.15)
    assert sum(runner.sent.values()) == len(messages) == 5
    assert runner.failed == 0


def test_empty_archive_is_a_clear_error(tmp_path):
    with pytest.raises(SystemExit, match="Aucune position"):
        rp.last_ingest_ms(tmp_path)
