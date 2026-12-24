"""Tests du parseur Digitraffic (MQTT) → enregistrements Kafka."""

import pytest

from darkfleet.ais_parser import AisParseError, normalize_rest_vessel, parse_message
from darkfleet.config import TOPIC_POSITIONS, TOPIC_STATIC, ConfigError, parse_bbox

MMSI = 230939370
LOCATION_TOPIC = f"vessels-v2/{MMSI}/location"
METADATA_TOPIC = f"vessels-v2/{MMSI}/metadata"


def location(**overrides):
    """Message réel reçu le 2026-12-22 (MMSI et nom changés)."""
    return {"cog": 279.1, "heading": 282, "lat": 60.05, "lon": 25.68, "navStat": 0, "posAcc": True,
            "raim": False, "rot": 127, "sog": 9.0, "time": 1797952680, **overrides}


def metadata(**overrides):
    return {"callSign": "UBEG6", "destination": "PRIM RU ", "draught": 48, "eta": 660544, "imo": 9311543,
            "name": "EXEMPLE@@", "posType": 15, "refA": 15, "refB": 20, "refC": 6, "refD": 7,
            "timestamp": 1797952682383, "type": 52, **overrides}


class TestLocation:
    def test_fields_are_mapped(self):
        parsed = parse_message(LOCATION_TOPIC, location(), 5, ship_name="EXEMPLE")
        assert (parsed.topic, parsed.key) == (TOPIC_POSITIONS, str(MMSI))
        value = parsed.value
        assert (value["mmsi"], value["lat"], value["lon"]) == (MMSI, 60.05, 25.68)
        assert (value["sog"], value["cog"], value["heading"], value["nav_status"]) == (9.0, 279.1, 282, 0)
        assert (value["source"], value["ais_class"], value["ship_name"]) == ("live", "A", "EXEMPLE")

    def test_location_time_is_in_seconds(self):
        assert parse_message(LOCATION_TOPIC, location(), 0).value["ts_ms"] == 1797952680000

    def test_sentinel_values_are_kept_for_spark(self):
        value = parse_message(LOCATION_TOPIC, location(heading=511, sog=102.3), 0).value
        assert (value["heading"], value["sog"]) == (511, 102.3)

    @pytest.mark.parametrize("overrides, reason", [
        ({"lat": None}, "missing_position"), ({"lon": "est"}, "missing_position"),
        ({"time": None}, "bad_time"), ({"time": True}, "bad_time"), ({"time": float("nan")}, "bad_time"),
    ])
    def test_unusable_location_is_rejected(self, overrides, reason):
        with pytest.raises(AisParseError) as error:
            parse_message(LOCATION_TOPIC, location(**overrides), 0)
        assert error.value.reason == reason


class TestMetadata:
    def test_fields_and_units(self):
        parsed = parse_message(METADATA_TOPIC, metadata(), 7)
        assert parsed.topic == TOPIC_STATIC
        value = parsed.value
        assert value["ts_ms"] == 1797952682383                     # millisecondes, contrairement aux positions
        assert (value["name"], value["destination"], value["callsign"]) == ("EXEMPLE", "PRIM RU", "UBEG6")
        assert (value["ship_type"], value["imo"]) == (52, 9311543)
        assert (value["length_m"], value["width_m"]) == (35, 13)
        assert value["draught_m"] == pytest.approx(4.8)            # diffusé en décimètres

    def test_missing_dimensions_give_none(self):
        value = parse_message(METADATA_TOPIC, metadata(refA=None, draught=None), 0).value
        assert (value["length_m"], value["draught_m"]) == (None, None)

    def test_rest_vessel_gives_the_same_record_as_mqtt(self):
        source = metadata()
        renamed = {"type": "shipType", "refA": "referencePointA", "refB": "referencePointB",
                   "refC": "referencePointC", "refD": "referencePointD", "posType": "posType"}
        rest = {renamed.get(k, k): v for k, v in source.items()} | {"mmsi": MMSI}
        topic, payload = normalize_rest_vessel(rest)
        assert parse_message(topic, payload, 0) == parse_message(METADATA_TOPIC, source, 0)


@pytest.mark.parametrize("topic, reason", [
    ("vessels-v2/status", "unsupported_type"), ("vessels-v2/1/autre", "unsupported_type"),
    ("vessels-v2/abc/location", "bad_mmsi"),
])
def test_unknown_topics_are_rejected(topic, reason):
    with pytest.raises(AisParseError) as error:
        parse_message(topic, location(), 0)
    assert error.value.reason == reason


def test_payload_must_be_an_object():
    with pytest.raises(AisParseError):
        parse_message(LOCATION_TOPIC, [1, 2], 0)


class TestBbox:
    def test_valid_bbox(self):
        box = parse_bbox("59.0,22.5,60.8,30.3")
        assert box.contains(59.9, 25.5) and not box.contains(65.0, 24.0)
        assert box.contains(60.85, 25.0, margin=0.1)

    @pytest.mark.parametrize("bad", ["", "1,2,3", "a,b,c,d", "60.8,22,59,30", "59,30,60,22", "59,22,95,30"])
    def test_invalid_bbox(self, bad):
        with pytest.raises(ConfigError):
            parse_bbox(bad)
