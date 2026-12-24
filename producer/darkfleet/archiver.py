"""Archive les topics ais.raw et ais.static en fichiers Parquet partitionnés par date et heure.

Garantie « au moins une fois » : les offsets Kafka ne sont validés qu'après l'écriture
du fichier sur disque. Un arrêt brutal peut donc produire des doublons (dédupliqués par
Spark), mais jamais de perte.

Arborescence : <ARCHIVE_DIR>/<topic>/date=AAAA-MM-JJ/hour=HH/part-<horodatage>-<id>.parquet
"""

from __future__ import annotations

import logging
import os
import signal
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from . import config
from .kafka_io import decode, is_real_error, make_consumer

FLUSH_EVERY_RECORDS = 20_000
FLUSH_EVERY_S = 300  # 5 min : ~12 fichiers/heure/topic, évite le problème des « petits fichiers »
POLL_TIMEOUT_S = 1.0
MAX_SKIPPED_SHARE = 0.05

POSITION_SCHEMA = pa.schema([
    ("mmsi", pa.int64()), ("ts_ms", pa.int64()), ("ingest_ms", pa.int64()), ("source", pa.string()),
    ("ais_class", pa.string()), ("lat", pa.float64()), ("lon", pa.float64()),
    ("sog", pa.float64()), ("cog", pa.float64()), ("heading", pa.int32()),
    ("nav_status", pa.int32()), ("position_accuracy", pa.bool_()),
    ("ship_name", pa.string()),
])
STATIC_SCHEMA = pa.schema([
    ("mmsi", pa.int64()), ("ts_ms", pa.int64()), ("ingest_ms", pa.int64()), ("source", pa.string()),
    ("name", pa.string()), ("ship_type", pa.int32()), ("imo", pa.int64()),
    ("callsign", pa.string()), ("destination", pa.string()), ("length_m", pa.float64()),
    ("width_m", pa.float64()), ("draught_m", pa.float64()),
])
SCHEMAS = {config.TOPIC_POSITIONS: POSITION_SCHEMA, config.TOPIC_STATIC: STATIC_SCHEMA}

log = logging.getLogger("archiver")


def partition_of(ts_ms: int) -> tuple[str, str]:
    moment = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
    return moment.strftime("%Y-%m-%d"), moment.strftime("%H")


def to_table(rows: list[dict[str, Any]], schema: pa.Schema) -> tuple[pa.Table, int]:
    """Convertit en table Arrow. Si un enregistrement est mal typé, on l'écarte au lieu de
    bloquer tout l'archivage (sinon le même message ferait planter le service en boucle)."""
    try:
        return pa.Table.from_pylist(rows, schema=schema), 0
    except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
        kept = []
        for row in rows:
            try:
                pa.Table.from_pylist([row], schema=schema)
                kept.append(row)
            except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
                log.warning("Enregistrement mal typé écarté : %s", row)
        return pa.Table.from_pylist(kept, schema=schema), len(rows) - len(kept)


def write_partitioned(base: Path, topic: str, records: list[dict[str, Any]]) -> tuple[int, int]:
    """Écrit un fichier Parquet par (date, heure). Retourne (fichiers écrits, lignes écartées)."""
    groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for record in records:
        groups[partition_of(record["ts_ms"])].append(record)
    files = dropped = 0
    for (day, hour), rows in groups.items():
        table, bad = to_table(rows, SCHEMAS[topic])
        dropped += bad
        if table.num_rows == 0:
            continue
        folder = base / topic / f"date={day}" / f"hour={hour}"
        folder.mkdir(parents=True, exist_ok=True)
        name = f"part-{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}.parquet"
        tmp = folder / f".{name}.tmp"
        pq.write_table(table, tmp, compression="zstd")
        os.replace(tmp, folder / name)  # renommage atomique : jamais de fichier à moitié écrit
        files += 1
    return files, dropped


def _valid(record: dict[str, Any] | None, schema: pa.Schema) -> bool:
    ts_ms = record.get("ts_ms") if record else None
    return (
        isinstance(ts_ms, int) and not isinstance(ts_ms, bool) and ts_ms > 0
        and all(name in record for name in schema.names)
    )


class Archiver:
    def __init__(self, base: Path, consumer) -> None:
        self.base = base
        self.consumer = consumer
        self.buffers: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self.last_flush = time.monotonic()
        self.skipped = 0

    def buffered(self) -> int:
        return sum(len(rows) for rows in self.buffers.values())

    def add(self, topic: str, record: dict[str, Any] | None) -> None:
        if topic in SCHEMAS and _valid(record, SCHEMAS[topic]):
            self.buffers[topic].append(record)
        else:
            self.skipped += 1

    def flush_due(self) -> bool:
        return self.buffered() >= FLUSH_EVERY_RECORDS or (
            self.buffered() > 0 and time.monotonic() - self.last_flush >= FLUSH_EVERY_S
        )

    def flush(self) -> None:
        total = self.buffered()
        if total:
            files = 0
            for topic, rows in self.buffers.items():
                if rows:
                    written, dropped = write_partitioned(self.base, topic, rows)
                    files += written
                    self.skipped += dropped
            self.consumer.commit(asynchronous=False)
            # Un rejet massif n'est jamais normal : format du producer et schéma d'archive ont divergé.
            level = logging.WARNING if self.skipped > total * MAX_SKIPPED_SHARE else logging.INFO
            log.log(level, "Archivé %d enregistrement(s) dans %d fichier(s), %d ignoré(s)", total, files, self.skipped)
        self.buffers.clear()
        self.skipped = 0
        self.last_flush = time.monotonic()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    base = Path(os.environ.get("ARCHIVE_DIR", "data/raw"))
    consumer = make_consumer(config.kafka_bootstrap(), group_id="archiver")
    consumer.subscribe([config.TOPIC_POSITIONS, config.TOPIC_STATIC])
    archiver = Archiver(base, consumer)
    running = True

    def stop(*_: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    log.info("Archivage de %s vers %s", list(SCHEMAS), base.resolve())
    try:
        while running:
            message = consumer.poll(POLL_TIMEOUT_S)
            if message is not None:
                if is_real_error(message):
                    log.error("Erreur Kafka : %s", message.error())
                elif message.error() is None:
                    archiver.add(message.topic(), decode(message))
            if archiver.flush_due():
                archiver.flush()
        archiver.flush()
    finally:
        consumer.close()
        log.info("Archiver arrêté")


if __name__ == "__main__":
    main()
