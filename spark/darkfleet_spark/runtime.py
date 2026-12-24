"""Outils communs aux applications Spark : lecture d'un topic, arrêt propre."""

from __future__ import annotations

import json
import logging
import os
import signal
import threading

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.streaming.listener import StreamingQueryListener

log = logging.getLogger("runtime")


def read_topic(spark: SparkSession, bootstrap: str, topic: str, max_offsets: str = "50000") -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )


def total_offset(offsets: str | None) -> int:
    """Somme des positions de lecture sur toutes les partitions ('{"topic": {"0": 12, ...}}')."""
    parsed = json.loads(offsets) if offsets else None
    if not isinstance(parsed, dict):
        return 0
    return sum(n for partitions in parsed.values() for n in partitions.values())


class ProgressLog(StreamingQueryListener):
    """Écrit une ligne JSON par micro-lot : volume, durée, position de lecture (test de charge)."""

    def onQueryStarted(self, event) -> None:
        pass

    def onQueryProgress(self, event) -> None:
        progress = event.progress
        print("PROGRESS " + json.dumps({
            "query": progress.name, "batch": progress.batchId, "started": progress.timestamp,
            "rows": progress.numInputRows, "durations_ms": dict(progress.durationMs),
            "read": sum(total_offset(source.endOffset) for source in progress.sources),
        }), flush=True)

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        pass


def log_progress(spark: SparkSession) -> None:
    """Actif seulement si PROGRESS_LOG=1 : une ligne par lot serait du bruit en fonctionnement normal."""
    if os.environ.get("PROGRESS_LOG") == "1":
        logging.getLogger("py4j").setLevel(logging.WARNING)   # sinon une ligne par appel du listener
        spark.streams.addListener(ProgressLog())


def run_until_stopped(spark: SparkSession) -> None:
    """Attend qu'une requête s'arrête ou qu'un signal d'arrêt arrive (docker stop).

    Le driver Python est le processus principal du conteneur : il reçoit SIGTERM et arrête
    proprement les requêtes puis Spark, au lieu de voir la JVM couper le contexte en plein
    micro-lot. Si une requête échoue, l'exception remonte et le conteneur redémarre.
    """
    stopping = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stopping.set())
    try:
        while not stopping.is_set():
            if spark.streams.awaitAnyTermination(timeout=2):
                break
    finally:
        for query in spark.streams.active:
            log.info("Arrêt de la requête %s", query.name)
            query.stop()
        spark.stop()
        log.info("Application arrêtée proprement")
