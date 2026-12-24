"""Écriture d'un micro-lot : PostgreSQL (idempotent) et topic Kafka ais.clean."""

from __future__ import annotations

import os
from dataclasses import dataclass

import psycopg
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .cleaning import OUTPUT_COLUMNS

STAGING_TABLE = "positions_staging"
DB_COLUMNS = OUTPUT_COLUMNS + ["processed_ts"]


@dataclass(frozen=True)
class DbConfig:
    host: str
    port: int
    name: str
    user: str
    password: str

    @classmethod
    def from_env(cls) -> "DbConfig":
        password = os.environ.get("DB_PASSWORD", "")
        if not password:
            raise RuntimeError("DB_PASSWORD manquant : renseignez-le dans .env")
        return cls(
            host=os.environ.get("DB_HOST", "timescaledb"),
            port=int(os.environ.get("DB_PORT", "5432")),
            name=os.environ.get("DB_NAME", "darkfleet"),
            user=os.environ.get("DB_USER", "darkfleet"),
            password=password,
        )

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.name}"

    def connect(self) -> psycopg.Connection:
        return psycopg.connect(host=self.host, port=self.port, dbname=self.name, user=self.user,
                               password=self.password)


def truncate_staging(db: DbConfig) -> None:
    with db.connect() as conn:
        conn.execute(f"TRUNCATE {STAGING_TABLE}")


def write_staging(df: DataFrame, db: DbConfig, batch_id: int) -> None:
    (
        df.withColumn("batch_id", F.lit(batch_id).cast("long"))
        .write.format("jdbc")
        .option("url", db.jdbc_url)
        .option("dbtable", STAGING_TABLE)
        .option("user", db.user)
        .option("password", db.password)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", 5000)
        .option("stringtype", "unspecified")
        .mode("append")
        .save()
    )


def merge_staging(db: DbConfig, quality: dict[str, int]) -> int:
    """Fusionne la table tampon dans positions (ON CONFLICT DO NOTHING) et enregistre les
    métriques qualité, dans une même transaction. Retourne le nombre de lignes insérées."""
    cols = ", ".join(DB_COLUMNS)
    with db.connect() as conn, conn.transaction():
        inserted = conn.execute(
            f"INSERT INTO positions ({cols}) SELECT {cols} FROM {STAGING_TABLE} "
            "ON CONFLICT (mmsi, ts) DO NOTHING"
        ).rowcount
        record = {**quality, "kept": inserted, "duplicates": quality["staged"] - inserted}
        record.pop("staged")
        names = ", ".join(record)
        values = ", ".join(f"%({k})s" for k in record)
        conn.execute(f"INSERT INTO etl_quality ({names}) VALUES ({values})", record)
    return inserted


def kafka_records(df: DataFrame) -> DataFrame:
    """Messages ais.clean (clé = MMSI), dans l'ordre chronologique pour chaque navire.

    La déduplication répartit les positions d'un navire entre plusieurs tâches, qui publient en
    parallèle : sans ce regroupement, les détecteurs les reçoivent dans le désordre et ignorent
    les retardataires.
    """
    return df.repartition("mmsi").sortWithinPartitions("ts").select(
        F.col("mmsi").cast("string").alias("key"),
        F.to_json(F.struct(*[F.col(c) for c in DB_COLUMNS])).alias("value"),
    )


def write_kafka(df: DataFrame, bootstrap: str, topic: str) -> None:
    (
        kafka_records(df)
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", topic)
        .save()
    )
