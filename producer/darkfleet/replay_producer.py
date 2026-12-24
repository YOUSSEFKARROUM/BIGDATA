"""Rejoue dans Kafka le trafic réel archivé en Parquet, à vitesse réglable.

Sert à la démonstration (aucune dépendance au réseau) et au test de charge. Les messages
gardent leur ordre d'arrivée et leurs écarts d'origine, divisés par la vitesse. Toutes les
dates sont décalées de la même durée, pour que la dernière position rejouée tombe à la fin
prévue du replay : les détecteurs, qui raisonnent en temps d'événement, voient les mêmes
silences et les mêmes vitesses que dans l'enregistrement. `source` vaut « replay ».

REPLAY_PLAN : une vitesse (« 10 ») ou des paliers « vitesse x secondes » (« 1x75,10x75 »).
REPLAY_START : début dans l'enregistrement (ISO 8601, UTC) ; par défaut la première position.
"""

from __future__ import annotations

import csv
import heapq
import logging
import math
import os
import signal
import threading
import time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import config
from .kafka_io import encode, make_producer

log = logging.getLogger("replay")

READ_ROWS = 5_000
FLUSH_TIMEOUT_S = 30
Row = dict[str, Any]


@dataclass(frozen=True)
class Phase:
    speed: float
    wall_s: float                        # durée réelle du palier ; infinie pour une vitesse unique


def parse_plan(text: str) -> tuple[Phase, ...]:
    phases = []
    for part in text.split(","):
        speed_text, _, wall_text = part.strip().partition("x")
        try:
            phase = Phase(float(speed_text), float(wall_text) if wall_text else math.inf)
        except ValueError as exc:
            raise config.ConfigError(f"REPLAY_PLAN invalide : {part!r}") from exc
        if not (0 < phase.speed < math.inf and phase.wall_s > 0):
            raise config.ConfigError(f"REPLAY_PLAN : vitesse et durée doivent être positives : {part!r}")
        phases.append(phase)
    return tuple(phases)


def wall_offset(recorded_s: float, plan: tuple[Phase, ...]) -> float | None:
    """Instant réel (s depuis le début) où rejouer ce qui a été reçu à `recorded_s` ; None après la fin du plan."""
    wall = 0.0
    for phase in plan:
        covered = phase.speed * phase.wall_s
        if recorded_s <= covered:
            return wall + max(0.0, recorded_s) / phase.speed
        recorded_s -= covered
        wall += phase.wall_s
    return None


def recorded_span(plan: tuple[Phase, ...]) -> float:
    """Durée d'enregistrement couverte par le plan (s)."""
    return sum(phase.speed * phase.wall_s for phase in plan)


def _hours(folder: Path) -> list[Path]:
    return sorted(folder.glob("date=*/hour=*"))


def _read(folder: Path) -> pa.Table:
    tables = [pq.ParquetFile(path).read() for path in sorted(folder.glob("*.parquet"))]
    table = pa.concat_tables(tables)
    return table.filter(pc.equal(table["source"], "live")).sort_by("ingest_ms")


def _rows(table: pa.Table) -> Iterator[Row]:
    for batch in table.to_batches(max_chunksize=READ_ROWS):
        yield from batch.to_pylist()


def positions(base: Path) -> Iterator[Row]:
    """Heure par heure, pour ne jamais charger plusieurs jours en mémoire. Sans doublon :
    l'archiveur garantit « au moins une fois »."""
    for folder in _hours(base / config.TOPIC_POSITIONS):
        seen: set[tuple[int, int]] = set()
        for row in _rows(_read(folder)):
            key = (row["mmsi"], row["ts_ms"])
            if key not in seen:
                seen.add(key)
                yield row


def static_cards(base: Path) -> list[Row]:
    """Fiches des navires (quelques milliers par jour), dans l'ordre de réception."""
    rows = [row for folder in _hours(base / config.TOPIC_STATIC) for row in _rows(_read(folder))]
    return sorted(rows, key=lambda row: row["ingest_ms"])


def last_ingest_ms(base: Path) -> int:
    folders = _hours(base / config.TOPIC_POSITIONS)
    if not folders:
        raise SystemExit(f"Aucune position archivée dans {base}")
    return pc.max(_read(folders[-1])["ingest_ms"]).as_py()


def merged(base: Path, start_ms: int) -> Iterator[tuple[str, Row]]:
    """Positions à partir de start_ms, et fiches (y compris antérieures : on connaît déjà ces navires)."""
    tracks = ((r["ingest_ms"], 1, config.TOPIC_POSITIONS, r) for r in positions(base) if r["ingest_ms"] >= start_ms)
    cards = ((r["ingest_ms"], 0, config.TOPIC_STATIC, r) for r in static_cards(base))
    for _, _, topic, row in heapq.merge(cards, tracks, key=lambda item: item[:2]):
        yield topic, row


def shifted(row: Row, shift_ms: int) -> Row:
    return {**row, "ts_ms": row["ts_ms"] + shift_ms, "ingest_ms": row["ingest_ms"] + shift_ms, "source": "replay"}


class Replay:
    def __init__(self, producer, topics: dict[str, str], plan: tuple[Phase, ...], stop: threading.Event) -> None:
        self.producer, self.topics, self.plan, self.stop = producer, topics, plan, stop
        self.sent: Counter[tuple[int, str]] = Counter()      # (seconde réelle, topic) → messages
        self.failed = 0
        self.max_delay_s = 0.0

    def _delivered(self, error, _message) -> None:
        if error is not None:
            self.failed += 1

    def _send(self, topic: str, row: Row) -> None:
        while True:
            try:
                self.producer.produce(self.topics[topic], key=str(row["mmsi"]), value=encode(row),
                                      on_delivery=self._delivered)
                return
            except BufferError:                              # file pleine : on attend, on ne perd rien
                self.producer.poll(0.1)

    def run(self, messages: Iterable[tuple[str, Row]], start_ms: int, end_ms: int) -> None:
        """Bloque jusqu'à la fin. `end_ms` : dernière réception rejouée, calée sur la fin prévue."""
        began = time.time()
        total = wall_offset((end_ms - start_ms) / 1000, self.plan)
        shift_ms = int((began + total) * 1000) - end_ms
        for topic, row in messages:
            if row["ingest_ms"] > end_ms or self.stop.is_set():
                break
            due = began + wall_offset((row["ingest_ms"] - start_ms) / 1000, self.plan)
            wait = due - time.time()
            if wait > 0.005:
                self.producer.poll(0)
                self.stop.wait(wait)
            self.max_delay_s = max(self.max_delay_s, -wait)
            self._send(topic, shifted(row, shift_ms))
            self.sent[int(time.time()), topic] += 1
        left = self.producer.flush(FLUSH_TIMEOUT_S)
        log.info("Replay terminé : %d message(s) en %.0f s, %d échec(s), %d non livré(s), retard max du replay %.2f s",
                 sum(self.sent.values()), time.time() - began, self.failed, left, self.max_delay_s)


def write_counts(path: Path, sent: Counter[tuple[int, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(["second", "topic", "messages"])
        writer.writerows((second, topic, n) for (second, topic), n in sorted(sent.items()))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    base = Path(os.environ.get("ARCHIVE_DIR", "data/raw"))
    plan = parse_plan(os.environ.get("REPLAY_PLAN", "10"))
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    recorded_end = last_ingest_ms(base)
    start_text = os.environ.get("REPLAY_START", "")
    if start_text:
        moment = datetime.fromisoformat(start_text)
        start_ms = int((moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)).timestamp() * 1000)
    else:
        start_ms = next(positions(base))["ingest_ms"]
    end_ms = int(min(recorded_end, start_ms + recorded_span(plan) * 1000))
    if end_ms <= start_ms:
        raise SystemExit("REPLAY_START est après la fin de l'enregistrement")
    topics = {config.TOPIC_POSITIONS: os.environ.get("REPLAY_RAW_TOPIC", "replay.raw"),
              config.TOPIC_STATIC: os.environ.get("REPLAY_STATIC_TOPIC", "replay.static")}
    log.info("Replay de %.0f min de trafic réel, plan %s, vers %s", (end_ms - start_ms) / 60_000, plan,
             list(topics.values()))
    replay = Replay(make_producer(config.kafka_bootstrap()), topics, plan, stop)
    replay.run(merged(base, start_ms), start_ms, end_ms)
    if os.environ.get("REPLAY_COUNTS"):
        write_counts(Path(os.environ["REPLAY_COUNTS"]), replay.sent)


if __name__ == "__main__":
    main()
