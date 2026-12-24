"""Étape [1] du pipeline : lecture, contrôle qualité, normalisation et enrichissement des positions.

Chaque règle est une expression Spark nommée : on peut ainsi compter, par micro-lot, combien
de messages chaque règle a rejetés ou corrigés (table etl_quality).
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from . import geo

POSITION_SCHEMA = T.StructType([
    T.StructField("mmsi", T.LongType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("ingest_ms", T.LongType()),
    T.StructField("source", T.StringType()),
    T.StructField("ais_class", T.StringType()),
    T.StructField("lat", T.DoubleType()),
    T.StructField("lon", T.DoubleType()),
    T.StructField("sog", T.DoubleType()),
    T.StructField("cog", T.DoubleType()),
    T.StructField("heading", T.IntegerType()),
    T.StructField("nav_status", T.IntegerType()),
    T.StructField("position_accuracy", T.BooleanType()),
    T.StructField("ship_name", T.StringType()),
])

MMSI_MIN, MMSI_MAX = 100_000_000, 999_999_999
ZONE_MARGIN_DEG = 0.1
MAX_FUTURE_MS = 5 * 60 * 1000          # horloge du récepteur en avance de plus de 5 min
MAX_AGE_MS = 6 * 3600 * 1000           # message reçu plus de 6 h après l'observation
SOG_NOT_AVAILABLE = 102.2              # 102.3 = « non disponible » (on garde une marge d'arrondi)
HEADING_NOT_AVAILABLE = 511
NAV_STATUS_UNDEFINED = 15

REJECT_REASONS = ("bad_mmsi", "bad_position", "out_of_zone", "bad_time")

OUTPUT_COLUMNS = [
    "ts", "mmsi", "source", "ais_class", "lat", "lon", "sog", "cog", "heading", "nav_status",
    "ship_name", "mid", "flag", "h3_r7", "h3_r9", "nearest_port", "dist_port_nm", "ingest_ts",
]


@dataclass(frozen=True)
class Zone:
    lat_min: float
    lon_min: float
    lat_max: float
    lon_max: float

    @classmethod
    def parse(cls, text: str) -> "Zone":
        lat_min, lon_min, lat_max, lon_max = (float(x) for x in text.split(","))
        return cls(lat_min, lon_min, lat_max, lon_max)


def parse_kafka(df: DataFrame) -> DataFrame:
    """Messages Kafka (value = JSON) → colonnes typées. Le JSON illisible donne une ligne nulle."""
    return df.select(F.from_json(F.col("value").cast("string"), POSITION_SCHEMA).alias("p")).select("p.*")


def _reject_reason(zone: Zone) -> Column:
    lat, lon = F.col("lat"), F.col("lon")
    bad_mmsi = F.col("mmsi").isNull() | ~F.col("mmsi").between(MMSI_MIN, MMSI_MAX)
    bad_position = (
        lat.isNull() | lon.isNull() | (F.abs(lat) > 90) | (F.abs(lon) > 180) | ((lat == 0) & (lon == 0))
    )
    out_of_zone = ~(
        lat.between(zone.lat_min - ZONE_MARGIN_DEG, zone.lat_max + ZONE_MARGIN_DEG)
        & lon.between(zone.lon_min - ZONE_MARGIN_DEG, zone.lon_max + ZONE_MARGIN_DEG)
    )
    ts, ingest = F.col("ts_ms"), F.col("ingest_ms")
    bad_time = ts.isNull() | ingest.isNull() | (ts > ingest + MAX_FUTURE_MS) | (ts < ingest - MAX_AGE_MS)
    # L'ordre compte : on retient le premier motif rencontré.
    return (
        F.when(bad_mmsi, "bad_mmsi")
        .when(bad_position, "bad_position")
        .when(out_of_zone, "out_of_zone")
        .when(bad_time, "bad_time")
    )


# Les expressions ci-dessous ne dépendent pas des données : elles sont construites une seule
# fois puis réutilisées à chaque micro-lot. Les reconstruire coûtait ~3 s par lot (centaines
# d'appels Python → JVM via py4j pour les 16 ports et les 90 pavillons).

@lru_cache(maxsize=4)
def _annotate_columns(zone: Zone) -> dict[str, Column]:
    sog_na = F.col("sog").isNull() | (F.col("sog") >= SOG_NOT_AVAILABLE) | (F.col("sog") < 0)
    heading_na = F.col("heading").isNull() | (F.col("heading") > 359)  # 511 = non disponible
    cog_na = F.col("cog").isNull() | (F.col("cog") >= 360) | (F.col("cog") < 0)
    return {
        "reject_reason": _reject_reason(zone),
        "sog_na": sog_na,
        "heading_na": heading_na,
        "cog_na": cog_na,
        "sog": F.when(~sog_na, F.col("sog")),
        "heading": F.when(~heading_na, F.col("heading")),
        "cog": F.when(~cog_na, F.col("cog")),
        "nav_status": F.when(F.col("nav_status") != NAV_STATUS_UNDEFINED, F.col("nav_status")),
        "ts": F.timestamp_millis(F.col("ts_ms")),
        "ingest_ts": F.timestamp_millis(F.col("ingest_ms")),
    }


@lru_cache(maxsize=1)
def _quality_aggregates() -> tuple[Column, ...]:
    valid = F.col("reject_reason").isNull()
    aggs = [F.count(F.lit(1)).alias("received")]
    aggs += [F.sum((F.col("reject_reason") == r).cast("int")).alias(r) for r in REJECT_REASONS]
    aggs += [
        F.sum((valid & F.col(flag)).cast("int")).alias(name)
        for flag, name in (("sog_na", "sog_unavailable"), ("heading_na", "heading_unavailable"),
                           ("cog_na", "cog_unavailable"))
    ]
    return tuple(aggs)


@lru_cache(maxsize=1)
def _enrich_columns() -> tuple[dict[str, Column], dict[str, Column]]:
    """Deux étapes : le port le plus proche (struct) est calculé une fois puis découpé."""
    mid = (F.col("mmsi") / 1_000_000).cast("int")
    first = {
        "mid": mid,
        "flag": geo.flag_of(mid),
        "h3_r7": geo.h3_r7(F.col("lat"), F.col("lon")),
        "h3_r9": geo.h3_r9(F.col("lat"), F.col("lon")),
        "_port": geo.nearest_port(F.col("lat"), F.col("lon")),
        "source": F.coalesce(F.col("source"), F.lit("live")),
    }
    second = {
        "nearest_port": F.col("_port.name"),
        "dist_port_nm": F.round(F.col("_port.dist"), 3),
    }
    return first, second


def annotate(df: DataFrame, zone: Zone) -> DataFrame:
    """Ajoute le motif de rejet éventuel et remplace les valeurs sentinelles AIS par NULL."""
    return df.withColumns(_annotate_columns(zone))


def quality_counts(annotated: DataFrame) -> dict[str, int]:
    """Compte, en une seule passe, les rejets par motif et les valeurs corrigées."""
    row = annotated.agg(*_quality_aggregates()).first()
    return {key: int(row[key] or 0) for key in row.asDict()}


def enrich(valid: DataFrame) -> DataFrame:
    """Ajoute pavillon, cellules H3 et port le plus proche ; déduplique dans le micro-lot."""
    first, second = _enrich_columns()
    return (
        valid.dropDuplicates(["mmsi", "ts"])
        .withColumns(first)
        .withColumns(second)
        .select(*OUTPUT_COLUMNS)
    )
