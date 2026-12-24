"""Application Spark de détection : lit ais.clean et maintient un état par navire.

Requête « gaps » (détecteur [2]) : coupures de balise AIS, avec un minuteur en temps
d'événement par navire (applyInPandasWithState). Les coupures sont écrites dans `gaps` puis
qualifiées (suspecte, panne de réception, couverture inconnue) : voir darkfleet_spark/gap_sink.py.

Requête « encounters » (détecteur [3]) : rencontres en mer, par jointure flux-flux des positions
lentes avec elles-mêmes (clé H3 + fenêtre de ±3 min), puis regroupement en épisodes en SQL :
voir darkfleet_spark/encounters.py et encounter_sink.py.

Requête « anomalies » (détecteur [4]) : sauts de position impossibles et fenêtres de trajectoire
notées par une Isolation Forest : voir darkfleet_spark/anomalies.py, forest.py et anomaly_sink.py.

Séparée de clean_enrich : un détecteur peut être arrêté, modifié et relancé sans interrompre
l'ingestion ; il reprend depuis son checkpoint (état des navires compris).
"""

from __future__ import annotations

import logging
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.state import GroupStateTimeout

from darkfleet_spark import (anomalies, anomaly_sink, cleaning, encounter_sink, encounters, forest, gap_sink,
                             gaps, sinks)
from darkfleet_spark.runtime import log_progress, read_topic, run_until_stopped

log = logging.getLogger("detect")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
CLEAN_TOPIC = os.environ.get("CLEAN_TOPIC", "ais.clean")
CHECKPOINT = os.environ.get("GAPS_CHECKPOINT_DIR", "/opt/checkpoints/gaps")
ENCOUNTERS_CHECKPOINT = os.environ.get("ENCOUNTERS_CHECKPOINT_DIR", "/opt/checkpoints/encounters")
ANOMALIES_CHECKPOINT = os.environ.get("ANOMALIES_CHECKPOINT_DIR", "/opt/checkpoints/anomalies")
TRIGGER = os.environ.get("DETECT_TRIGGER_INTERVAL", "30 seconds")
# Retard toléré : au-delà, une position est ignorée par l'état (elle est déjà en base).
WATERMARK_DELAY = os.environ.get("WATERMARK_DELAY", "2 minutes")

CLEAN_SCHEMA = T.StructType([
    T.StructField("ts", T.TimestampType()), T.StructField("mmsi", T.LongType()),
    T.StructField("source", T.StringType()), T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()), T.StructField("sog", T.DoubleType()),
    T.StructField("nav_status", T.IntegerType()), T.StructField("ship_name", T.StringType()),
    T.StructField("flag", T.StringType()), T.StructField("nearest_port", T.StringType()),
    T.StructField("dist_port_nm", T.DoubleType()), T.StructField("h3_r7", T.StringType()),
])


def parse_clean(df: DataFrame) -> DataFrame:
    return (
        df.select(F.from_json(F.col("value").cast("string"), CLEAN_SCHEMA).alias("p")).select("p.*")
        .filter(F.col("ts").isNotNull() & F.col("mmsi").isNotNull())
        .withColumn("ts_ms", F.unix_millis("ts"))
    )


def gap_events(positions: DataFrame, zone: cleaning.Zone) -> DataFrame:
    return (
        positions.withWatermark("ts", WATERMARK_DELAY)
        .select("ts", *gaps.INPUT_COLUMNS)           # Spark convertit chaque colonne transmise, utile ou non
        .groupBy("mmsi")
        .applyInPandasWithState(
            gaps.make_handler(zone), gaps.EVENT_SCHEMA, gaps.STATE_SCHEMA, "append",
            GroupStateTimeout.EventTimeTimeout,
        )
    )


def anomaly_events(positions: DataFrame) -> DataFrame:
    return (
        positions.withWatermark("ts", WATERMARK_DELAY)
        .select("ts", "mmsi", *anomalies.INPUT_COLUMNS)
        .groupBy("mmsi")
        .applyInPandasWithState(
            anomalies.spark_handler, anomalies.EVENT_SCHEMA, anomalies.STATE_SCHEMA, "append",
            GroupStateTimeout.EventTimeTimeout,
        )
    )


def process_anomalies(events: DataFrame, batch_id: int, db: sinks.DbConfig, model: forest.Forest | None) -> None:
    """Quelques dizaines de lignes par lot : la notation se fait dans le driver."""
    started = time.monotonic()
    rows = [row.asDict() for row in events.collect()]
    if not rows:
        return
    jumps = [r for r in rows if r["kind"] == "saut"]
    unusual, scored = forest.score_windows(model, [r for r in rows if r["kind"] == "fenetre"])
    with db.connect() as conn, conn.transaction():
        anomaly_sink.write(conn, jumps + unusual)
    log.info("Anomalies, lot %d : %d saut(s), %d fenêtre(s) anormale(s) sur %d notées en %d ms", batch_id,
             len(jumps), len(unusual), scored, int((time.monotonic() - started) * 1000))


def process_gaps(events: DataFrame, batch_id: int, db: sinks.DbConfig) -> None:
    started = time.monotonic()
    events = events.persist()
    try:
        if events.isEmpty():
            return
        verdicts = gap_sink.write(events, db, batch_id, gaps.GAP_MINUTES)
        log.info("Coupures, lot %d : %s en %d ms", batch_id, verdicts,
                 int((time.monotonic() - started) * 1000))
    finally:
        events.unpersist()


def process_encounters(pairs: DataFrame, batch_id: int, db: sinks.DbConfig) -> None:
    started = time.monotonic()
    summary = encounters.summarize(pairs).persist()
    try:
        if summary.isEmpty():
            encounter_sink.close_only(db, encounters.ENCOUNTER_MIN_MINUTES)
            return
        verdicts = encounter_sink.write(summary, db, batch_id, encounters.ENCOUNTER_MIN_MINUTES)
        log.info("Rencontres, lot %d : %d paire(s) observée(s), épisodes actifs %s en %d ms", batch_id,
                 summary.count(), verdicts, int((time.monotonic() - started) * 1000))
    finally:
        summary.unpersist()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")
    zone = cleaning.Zone.parse(os.environ.get("AIS_BBOX", "59.0,22.5,60.8,30.3"))
    db = sinks.DbConfig.from_env()
    spark = (
        SparkSession.builder.appName("darkfleet-detect")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "6")
        # État par navire stocké dans RocksDB (hors du tas Java) : supporte des milliers de navires.
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log_progress(spark)
    gaps_query = (
        gap_events(parse_clean(read_topic(spark, KAFKA_BOOTSTRAP, CLEAN_TOPIC)), zone)
        .writeStream.foreachBatch(lambda df, bid: process_gaps(df, bid, db))
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=TRIGGER)
        .queryName("gaps")
        .start()
    )
    slow = encounters.slow_positions(
        parse_clean(read_topic(spark, KAFKA_BOOTSTRAP, CLEAN_TOPIC)).withWatermark("ts", WATERMARK_DELAY)
    )
    encounters_query = (
        encounters.proximity_pairs(slow)
        .writeStream.foreachBatch(lambda df, bid: process_encounters(df, bid, db))
        .option("checkpointLocation", ENCOUNTERS_CHECKPOINT)
        .trigger(processingTime=TRIGGER)
        .queryName("encounters")
        .start()
    )
    model = forest.load()
    (
        anomaly_events(parse_clean(read_topic(spark, KAFKA_BOOTSTRAP, CLEAN_TOPIC)))
        .writeStream.foreachBatch(lambda df, bid: process_anomalies(df, bid, db, model))
        .option("checkpointLocation", ANOMALIES_CHECKPOINT)
        .trigger(processingTime=TRIGGER)
        .queryName("anomalies")
        .start()
    )
    log.info("Requête anomalies démarrée, modèle : %s", model.info if model else "aucun (règle des sauts seule)")
    log.info("Requêtes démarrées : %s (seuil de silence %.0f min), %s (rencontre confirmée après %.0f min), "
             "toutes les %s, retard toléré %s", gaps_query.name, gaps.GAP_MINUTES, encounters_query.name,
             encounters.ENCOUNTER_MIN_MINUTES, TRIGGER, WATERMARK_DELAY)
    run_until_stopped(spark)


if __name__ == "__main__":
    main()
