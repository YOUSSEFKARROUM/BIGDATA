"""Application Spark d'ingestion : deux requêtes de streaming dans la même application.

Requête « clean_enrich » : ais.raw → nettoyage → enrichissement → PostgreSQL + ais.clean.
Requête « vessel_registry » : ais.static → registre des navires et changements d'identité
(voir darkfleet_spark/registry.py).

Chaque micro-lot de clean_enrich :
  1. décode le JSON et annote chaque message (motif de rejet, valeurs sentinelles) ;
  2. compte les rejets et corrections (contrôle qualité) ;
  3. enrichit les messages valides (pavillon, H3, port le plus proche) ;
  4. écrit dans une table tampon puis fusionne dans positions sans doublon ;
  5. publie les positions propres dans ais.clean pour les détecteurs (jours 4 à 9).
"""

from __future__ import annotations

import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from darkfleet_spark import cleaning, registry, sinks
from darkfleet_spark.runtime import log_progress, read_topic, run_until_stopped

log = logging.getLogger("clean_enrich")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
SOURCE_TOPIC = os.environ.get("RAW_TOPIC", "ais.raw")
CLEAN_TOPIC = os.environ.get("CLEAN_TOPIC", "ais.clean")
CHECKPOINT = os.environ.get("CHECKPOINT_DIR", "/opt/checkpoints/clean_enrich")
TRIGGER = os.environ.get("TRIGGER_INTERVAL", "10 seconds")
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "50000")
STATIC_TOPIC = os.environ.get("STATIC_TOPIC", "ais.static")
REGISTRY_CHECKPOINT = os.environ.get("REGISTRY_CHECKPOINT_DIR", "/opt/checkpoints/vessel_registry")
REGISTRY_TRIGGER = "30 seconds"  # les fiches statiques arrivent toutes les ~6 min par navire


class StepTimer:
    """Chronomètre chaque étape d'un micro-lot (diagnostic de performance, rapport)."""

    def __init__(self) -> None:
        self.start = self.last = time.monotonic()
        self.steps: dict[str, int] = {}

    def lap(self, name: str) -> None:
        now = time.monotonic()
        self.steps[name] = int((now - self.last) * 1000)
        self.last = now

    def total_ms(self) -> int:
        return int((time.monotonic() - self.start) * 1000)


def process_batch(batch: DataFrame, batch_id: int, zone: cleaning.Zone, db: sinks.DbConfig) -> None:
    timer = StepTimer()
    annotated = cleaning.annotate(cleaning.parse_kafka(batch), zone).persist()
    try:
        timer.lap("plan")
        quality = cleaning.quality_counts(annotated)
        timer.lap("qualite")
        if quality["received"] == 0:
            return
        valid = quality["received"] - sum(quality[r] for r in cleaning.REJECT_REASONS)
        clean = (
            cleaning.enrich(annotated.filter("reject_reason IS NULL"))
            .withColumn("processed_ts", F.current_timestamp())
            .persist()
        )
        timer.lap("plan_enrich")
        try:
            sinks.truncate_staging(db)
            timer.lap("truncate")
            if valid:
                sinks.write_staging(clean, db, batch_id)
                timer.lap("jdbc")
                sinks.write_kafka(clean, KAFKA_BOOTSTRAP, CLEAN_TOPIC)
                timer.lap("kafka")
        finally:
            clean.unpersist()
        # doublons = valides - insérés (doublons dans le lot ET déjà présents en base)
        quality.update(staged=valid, duration_ms=timer.total_ms())
        inserted = sinks.merge_staging(db, {"batch_id": batch_id, **quality})
        timer.lap("merge")
        log.info("Lot %d : %d reçus, %d insérés, %d rejetés, %d doublons en %d ms %s", batch_id,
                 quality["received"], inserted, quality["received"] - valid, valid - inserted,
                 timer.total_ms(), timer.steps)
    finally:
        annotated.unpersist()


def process_static(batch: DataFrame, batch_id: int, db: sinks.DbConfig) -> None:
    started = time.monotonic()
    prepared = registry.prepare(registry.parse_kafka(batch)).persist()
    try:
        if prepared.isEmpty():
            return
        upserted, changes = registry.write(prepared, db, batch_id)
        log.info("Registre, lot %d : %d fiche(s) mises à jour, %d changement(s) d'identité en %d ms",
                 batch_id, upserted, changes, int((time.monotonic() - started) * 1000))
    finally:
        prepared.unpersist()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    zone = cleaning.Zone.parse(os.environ.get("AIS_BBOX", "59.0,22.5,60.8,30.3"))
    db = sinks.DbConfig.from_env()
    spark = (
        SparkSession.builder.appName("darkfleet-clean-enrich")
        .config("spark.sql.session.timeZone", "UTC")
        # Aucun état dans ces requêtes : deux tâches (une par cœur) suffisent après regroupement.
        # Avec 6, chaque lot de 130 messages payait 6 connexions JDBC et 6 appels Python.
        .config("spark.sql.shuffle.partitions", os.environ.get("CLEAN_SHUFFLE_PARTITIONS", "2"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log_progress(spark)
    clean_query = (
        read_topic(spark, KAFKA_BOOTSTRAP, SOURCE_TOPIC, MAX_OFFSETS)
        .writeStream.foreachBatch(lambda df, bid: process_batch(df, bid, zone, db))
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=TRIGGER)
        .queryName("clean_enrich")
        .start()
    )
    registry_query = (
        read_topic(spark, KAFKA_BOOTSTRAP, STATIC_TOPIC, MAX_OFFSETS)
        .writeStream.foreachBatch(lambda df, bid: process_static(df, bid, db))
        .option("checkpointLocation", REGISTRY_CHECKPOINT)
        .trigger(processingTime=REGISTRY_TRIGGER)
        .queryName("vessel_registry")
        .start()
    )
    log.info("Requêtes démarrées : %s (toutes les %s), %s (toutes les %s)",
             clean_query.name, TRIGGER, registry_query.name, REGISTRY_TRIGGER)
    run_until_stopped(spark)


if __name__ == "__main__":
    main()
