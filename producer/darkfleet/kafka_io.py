"""Création des clients Kafka partagés par les services Python."""

from __future__ import annotations

import json
import logging
from typing import Any

from confluent_kafka import Consumer, KafkaError, Message, Producer

log = logging.getLogger(__name__)


def make_producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,     # pas de doublon si un envoi est retenté
        "linger.ms": 50,                # regroupe les messages en lots (débit)
        "compression.type": "lz4",
        "client.id": "darkfleet-producer",
    })


def make_consumer(bootstrap: str, group_id: str) -> Consumer:
    return Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,    # on valide les offsets seulement après écriture sur disque
    })


def encode(value: dict[str, Any]) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def decode(message: Message) -> dict[str, Any] | None:
    try:
        value = json.loads(message.value())
    except (TypeError, ValueError):
        log.warning("Message illisible ignoré (topic=%s offset=%s)", message.topic(), message.offset())
        return None
    return value if isinstance(value, dict) else None


def is_real_error(message: Message) -> bool:
    error = message.error()
    return error is not None and error.code() != KafkaError._PARTITION_EOF
