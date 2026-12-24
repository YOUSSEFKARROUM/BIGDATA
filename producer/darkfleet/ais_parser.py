"""Aplatit un message AIS de Digitraffic (MQTT) en un enregistrement simple pour Kafka.

Ce module ne fait que du *structurel* (lire les champs, typer, rejeter l'illisible).
Le nettoyage *sémantique* (valeurs sentinelles 511, 102.3, 91/181, doublons…) est fait
dans Spark (étape [1] du pipeline), pour que l'ETL soit visible et testable à un seul endroit.

Topics lus : vessels-v2/<mmsi>/location (heure en secondes) et vessels-v2/<mmsi>/metadata
(heure en millisecondes, tirant d'eau en décimètres). Le MMSI n'est que dans le nom du topic.
Digitraffic ne diffuse que la classe A et retire les navires de pêche (type 30).
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

from .config import TOPIC_POSITIONS, TOPIC_STATIC

TOPIC_ROOT = "vessels-v2"
_REST_TO_MQTT = {"shipType": "type", "referencePointA": "refA", "referencePointB": "refB",
                 "referencePointC": "refC", "referencePointD": "refD"}


class AisParseError(ValueError):
    """Message illisible. `reason` sert de compteur dans les statistiques."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason


@dataclass(frozen=True)
class ParsedMessage:
    topic: str
    key: str
    value: dict[str, Any]


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _int_or_none(value: Any) -> int | None:
    number = _number(value)
    return None if number is None else int(number)


def _text(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.replace("@", "").strip()  # l'AIS complète les chaînes avec des '@'
    return cleaned or None


def _epoch_ms(value: Any, factor: int) -> int:
    number = _number(value)
    if number is None:
        raise AisParseError("bad_time", repr(value))
    return int(number * factor)


def _sum_or_none(a: Any, b: Any) -> float | None:
    first, second = _number(a), _number(b)
    return None if first is None or second is None else first + second


def split_topic(topic: str) -> tuple[int, str]:
    """« vessels-v2/230939370/location » → (230939370, « location »)."""
    parts = topic.split("/")
    if len(parts) != 3 or parts[0] != TOPIC_ROOT or parts[2] not in ("location", "metadata"):
        raise AisParseError("unsupported_type", topic)
    if not (parts[1].isascii() and parts[1].isdigit()):
        raise AisParseError("bad_mmsi", parts[1])
    return int(parts[1]), parts[2]


def _position(mmsi: int, body: dict[str, Any], ingest_ms: int, source: str, ship_name: str | None) -> ParsedMessage:
    lat, lon = _number(body.get("lat")), _number(body.get("lon"))
    if lat is None or lon is None:
        raise AisParseError("missing_position", str(mmsi))
    value = {
        "mmsi": mmsi,
        "ts_ms": _epoch_ms(body.get("time"), 1000),
        "ingest_ms": ingest_ms,
        "source": source,
        "ais_class": "A",
        "lat": lat,
        "lon": lon,
        "sog": _number(body.get("sog")),
        "cog": _number(body.get("cog")),
        "heading": _int_or_none(body.get("heading")),
        "nav_status": _int_or_none(body.get("navStat")),
        "position_accuracy": bool(body.get("posAcc", False)),
        "ship_name": ship_name,
    }
    return ParsedMessage(TOPIC_POSITIONS, str(mmsi), value)


def _static(mmsi: int, body: dict[str, Any], ingest_ms: int, source: str) -> ParsedMessage:
    draught_dm = _number(body.get("draught"))
    value = {
        "mmsi": mmsi,
        "ts_ms": _epoch_ms(body.get("timestamp"), 1),
        "ingest_ms": ingest_ms,
        "source": source,
        "name": _text(body.get("name")),
        "ship_type": _int_or_none(body.get("type")),
        "imo": _int_or_none(body.get("imo")),
        "callsign": _text(body.get("callSign")),
        "destination": _text(body.get("destination")),
        "length_m": _sum_or_none(body.get("refA"), body.get("refB")),
        "width_m": _sum_or_none(body.get("refC"), body.get("refD")),
        "draught_m": None if draught_dm is None else draught_dm / 10,
    }
    return ParsedMessage(TOPIC_STATIC, str(mmsi), value)


def parse_message(topic: str, body: Any, ingest_ms: int, source: str = "live",
                  ship_name: str | None = None) -> ParsedMessage:
    """Transforme un message MQTT décodé en ParsedMessage, ou lève AisParseError.

    `source` vaut "live" (Digitraffic), "replay" ou "sim" (simulateur) : il suit la donnée
    jusqu'au tableau de bord, pour ne jamais confondre données réelles et synthétiques.
    """
    mmsi, kind = split_topic(topic)
    if not isinstance(body, dict):
        raise AisParseError("not_an_object", type(body).__name__)
    if kind == "location":
        return _position(mmsi, body, ingest_ms, source, ship_name)
    return _static(mmsi, body, ingest_ms, source)


def normalize_rest_vessel(vessel: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Fiche de l'API REST → (topic, message) identiques à ceux du flux MQTT."""
    payload = {_REST_TO_MQTT.get(key, key): value for key, value in vessel.items() if key != "mmsi"}
    return f"{TOPIC_ROOT}/{vessel.get('mmsi')}/metadata", payload
