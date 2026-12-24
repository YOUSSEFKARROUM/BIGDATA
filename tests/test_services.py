"""Tests du producer live et de l'archiver, avec de faux clients Kafka (pas de broker requis)."""

import json

import pyarrow.dataset as ds
import pytest
from darkfleet import archiver as arch
from darkfleet import live_producer
from darkfleet.config import parse_bbox
from darkfleet.live_producer import LiveFeed, Stats, handle_message
from tests.test_ais_parser import LOCATION_TOPIC, METADATA_TOPIC, MMSI, location, metadata


class FakeProducer:
    def __init__(self, full_times: int = 0):
        self.sent = []
        self.full_times = full_times

    def produce(self, topic, key, value, on_delivery):
        if self.full_times:
            self.full_times -= 1
            raise BufferError
        self.sent.append((topic, key, json.loads(value)))

    def poll(self, _timeout):
        return 0


class FakeConsumer:
    def __init__(self):
        self.commits = 0

    def commit(self, asynchronous=True):
        self.commits += 1


def record(mmsi=230000420, ts_ms=1741630952318, **extra):
    base = {name: None for name in arch.POSITION_SCHEMA.names}
    base.update(mmsi=mmsi, ts_ms=ts_ms, ingest_ms=ts_ms, ais_class="A", lat=59.9, lon=25.6)
    base.update(extra)
    return base


class TestHandleMessage:
    def test_valid_message_is_produced_with_mmsi_key(self):
        producer, stats = FakeProducer(), Stats()
        handle_message(LOCATION_TOPIC, json.dumps(location()), producer, stats)
        topic, key, value = producer.sent[0]
        assert (topic, key, value["mmsi"]) == ("ais.raw", str(MMSI), MMSI)
        assert stats.counts["produced_ais.raw"] == 1

    def test_invalid_json_is_counted_not_raised(self):
        producer, stats = FakeProducer(), Stats()
        handle_message(LOCATION_TOPIC, b"{oops", producer, stats)
        assert producer.sent == []
        assert stats.counts["rejected_bad_json"] == 1

    def test_buffer_full_once_is_retried(self):
        producer, stats = FakeProducer(full_times=1), Stats()
        handle_message(LOCATION_TOPIC, json.dumps(location()), producer, stats)
        assert len(producer.sent) == 1

    def test_buffer_full_twice_is_dropped_and_counted(self):
        producer, stats = FakeProducer(full_times=2), Stats()
        handle_message(LOCATION_TOPIC, json.dumps(location()), producer, stats)
        assert producer.sent == []
        assert stats.counts["dropped_buffer_full"] == 1


class TestLiveFeed:
    """Le flux couvre toute la Finlande : on ne garde que les navires vus dans la zone."""
    BOX = parse_bbox("59.0,22.5,60.8,30.3")

    def feed(self, *messages):
        producer = FakeProducer()
        live = LiveFeed(self.BOX, producer)
        for topic, payload in messages:
            live.on_payload(topic, json.dumps(payload))
        return producer.sent, live

    def test_position_outside_the_zone_is_filtered_and_counted(self):
        sent, live = self.feed((LOCATION_TOPIC, location(lat=65.0)))
        assert sent == [] and live.stats.counts["filtered_out_of_zone"] == 1

    def test_impossible_position_goes_to_spark_to_be_counted(self):
        sent, _ = self.feed((LOCATION_TOPIC, location(lat=91.0, lon=181.0)))
        assert [m[0] for m in sent] == ["ais.raw"]

    def test_metadata_waits_until_the_ship_enters_the_zone(self):
        sent, _ = self.feed((METADATA_TOPIC, metadata()), (LOCATION_TOPIC, location(lat=65.0)))
        assert sent == []
        sent, _ = self.feed((METADATA_TOPIC, metadata()), (LOCATION_TOPIC, location()),
                            (LOCATION_TOPIC, location(time=1797952690)))
        assert [m[0] for m in sent] == ["ais.static", "ais.raw", "ais.raw"]   # fiche envoyée une seule fois

    def test_metadata_of_a_ship_already_in_the_zone_is_published_at_once(self):
        sent, _ = self.feed((LOCATION_TOPIC, location()), (METADATA_TOPIC, metadata()))
        assert [m[0] for m in sent] == ["ais.raw", "ais.static"]

    def test_positions_carry_the_known_ship_name(self):
        sent, _ = self.feed((LOCATION_TOPIC, location()), (METADATA_TOPIC, metadata()), (LOCATION_TOPIC, location()))
        assert [m[2]["ship_name"] for m in sent if m[0] == "ais.raw"] == [None, "EXEMPLE"]

    def test_status_message_is_not_an_error(self):
        sent, live = self.feed(("vessels-v2/status", {"updated": 1}))
        assert sent == [] and not any(k.startswith("rejected") for k in live.stats.counts)

    def test_older_metadata_never_replaces_a_newer_one(self):
        sent, _ = self.feed((METADATA_TOPIC, metadata(name="NOUVEAU")),
                            (METADATA_TOPIC, metadata(name="ANCIEN", timestamp=1)), (LOCATION_TOPIC, location()))
        assert sent[0][2]["name"] == "NOUVEAU"


class TestInitialCards:
    def test_a_network_failure_at_startup_is_retried(self, monkeypatch):
        answers = [OSError("DNS"), [(METADATA_TOPIC, json.dumps(metadata()))]]

        def fake_fetch(_now_ms):
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        monkeypatch.setattr(live_producer, "fetch_cards", fake_fetch)
        producer = FakeProducer()
        live = LiveFeed(TestLiveFeed.BOX, producer)
        live_producer.load_cards(live, wait_s=0)
        live.on_payload(LOCATION_TOPIC, json.dumps(location()))
        assert [m[0] for m in producer.sent] == ["ais.static", "ais.raw"]

    def test_the_feed_starts_even_without_initial_cards(self, monkeypatch):
        def broken(_now_ms):
            raise OSError("DNS")

        monkeypatch.setattr(live_producer, "fetch_cards", broken)
        live_producer.load_cards(LiveFeed(TestLiveFeed.BOX, FakeProducer()), wait_s=0)


class TestArchiver:
    def test_records_are_split_by_hour(self, tmp_path):
        one_hour = 3_600_000
        files, dropped = arch.write_partitioned(
            tmp_path, "ais.raw", [record(), record(ts_ms=1741630952318 + one_hour)]
        )
        assert (files, dropped) == (2, 0)
        table = ds.dataset(tmp_path / "ais.raw", format="parquet", partitioning="hive").to_table()
        assert table.num_rows == 2
        assert sorted(table.column("hour").to_pylist()) == [18, 19]

    def test_badly_typed_record_is_dropped_not_fatal(self, tmp_path):
        files, dropped = arch.write_partitioned(tmp_path, "ais.raw", [record(), record(lat="nord")])
        assert (files, dropped) == (1, 1)

    def test_no_temporary_file_left(self, tmp_path):
        arch.write_partitioned(tmp_path, "ais.raw", [record()])
        assert not list(tmp_path.rglob("*.tmp"))

    def test_offsets_committed_only_after_write(self, tmp_path):
        consumer = FakeConsumer()
        archiver = arch.Archiver(tmp_path, consumer)
        archiver.add("ais.raw", record())
        archiver.add("ais.raw", {"mmsi": 1})          # incomplet : ignoré
        archiver.add("autre.topic", record())         # topic inconnu : ignoré
        assert archiver.buffered() == 1
        archiver.flush()
        assert consumer.commits == 1
        assert list(tmp_path.rglob("*.parquet"))

    def test_empty_flush_does_not_commit(self, tmp_path):
        consumer = FakeConsumer()
        arch.Archiver(tmp_path, consumer).flush()
        assert consumer.commits == 0


@pytest.mark.parametrize("topic, body", [
    ("vessels-v2/230694000/location", {"time": 1797959794, "lat": 59.7, "lon": 24.4}),
    ("vessels-v2/230694000/metadata", {"timestamp": 1797959794000, "name": "FINNECO 1"}),
])
def test_whatever_the_parser_produces_is_archived(topic, body):
    """Régression : un champ retiré du parseur faisait rejeter toutes les positions, sans erreur."""
    from darkfleet import archiver
    from darkfleet.ais_parser import parse_message
    message = parse_message(topic, body, ingest_ms=1797959795000)
    schema = archiver.SCHEMAS[message.topic]
    assert archiver._valid(message.value, schema)
    assert set(message.value) == set(schema.names)


def test_massive_rejection_is_reported_as_a_warning(tmp_path, caplog):
    archiver = arch.Archiver(tmp_path, FakeConsumer())
    archiver.add("ais.raw", record())
    for _ in range(5):
        archiver.add("ais.raw", {"mmsi": 1})
    archiver.flush()
    assert any(r.levelname == "WARNING" and "ignoré" in r.getMessage() for r in caplog.records)
