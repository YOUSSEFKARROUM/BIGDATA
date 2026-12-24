"""Détecteur [3] : rencontres en mer (transbordements navire-à-navire, « STS »).

Définition (inspirée de Global Fishing Watch, durées raccourcies pour la démonstration) :
deux navires à moins de MAX_DIST_NM l'un de l'autre, tous deux quasi immobiles (≤ MAX_SOG_KN),
loin d'un port (≥ MIN_PORT_NM), pendant au moins ENCOUNTER_MIN_MINUTES.

Côté Spark : jointure flux-flux des positions lentes avec elles-mêmes.
- Clé spatiale : cellule H3 de résolution 7 d'un côté, ses 6 voisines + elle-même de l'autre.
  Deux points à moins de 0,5 NM (926 m) sont toujours dans la même cellule ou dans deux cellules
  voisines (une cellule de résolution 7 fait environ 2,1 km de large). On ne compare donc que des
  navires proches : coût en O(n) au lieu de O(n²).
- Clé temporelle : positions à ±TIME_TOLERANCE l'une de l'autre (un navire lent n'émet que toutes
  les 3 min). Les watermarks bornent l'état de la jointure.
Le regroupement des observations en épisodes (début, fin, durée, verdict) est fait en SQL :
voir encounter_sink.py.
"""

from __future__ import annotations

import os

import h3
import pandas as pd
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.functions import pandas_udf

from .gaps import OFFSHORE_NM, STATIONARY_NAV_STATUS
from .geo import EARTH_RADIUS_NM

MAX_DIST_NM = 0.5
MAX_SOG_KN = 3.0
MIN_PORT_NM = 3.0
TIME_TOLERANCE = "3 minutes"
MERGE_GAP_S = 600                 # au-delà, une nouvelle proximité est une nouvelle rencontre
ENCOUNTER_MIN_MINUTES = float(os.environ.get("ENCOUNTER_MIN_MINUTES", "30"))

PAIR_COLUMNS = ["mmsi_a", "mmsi_b", "source", "obs_ts", "dist_nm", "lat", "lon",
                "name_a", "name_b", "flag_a", "flag_b", "sog_a", "sog_b", "dist_port_nm"]


@pandas_udf(T.ArrayType(T.StringType()))
def h3_disk(cells: pd.Series) -> pd.Series:
    """La cellule et ses voisines immédiates (anneau de rayon 1)."""
    return cells.map(lambda c: list(h3.grid_disk(c, 1)) if c else [])


def haversine_cols_nm(lat1: Column, lon1: Column, lat2: Column, lon2: Column) -> Column:
    p1, p2 = F.radians(lat1), F.radians(lat2)
    a = (F.sin((p2 - p1) / 2) ** 2
         + F.cos(p1) * F.cos(p2) * F.sin(F.radians(lon2 - lon1) / 2) ** 2)
    return 2 * EARTH_RADIUS_NM * F.asin(F.sqrt(a))


def slow_positions(positions: DataFrame) -> DataFrame:
    """Candidats : navires quasi immobiles, loin des ports, position localisée en H3.

    Un navire au mouillage près d'un port (rade d'Oust-Louga) a normalement des voisins immobiles :
    il est écarté. Au mouillage au large, il reste surveillé.
    """
    in_roadstead = (F.coalesce(F.col("nav_status"), F.lit(0)).isin(*STATIONARY_NAV_STATUS)
                    & (F.col("dist_port_nm") < OFFSHORE_NM))
    return positions.filter(
        ~in_roadstead &
        (F.col("sog") <= MAX_SOG_KN)
        & (F.col("dist_port_nm") >= MIN_PORT_NM)
        & F.col("h3_r7").isNotNull()
    ).select("mmsi", "ts", "source", "lat", "lon", "sog", "h3_r7", "ship_name", "flag", "dist_port_nm")


def proximity_pairs(slow: DataFrame) -> DataFrame:
    """Paires de navires proches au même moment (mmsi_a < mmsi_b). Fonctionne en batch et en flux."""
    # sign(b - a) = 1 équivaut à a.mmsi < b.mmsi. Écrit avec « < », Spark tente de le lire comme une
    # contrainte de watermark et journalise une longue erreur (sans effet) à chaque micro-lot.
    a = slow.alias("a")
    b = slow.withColumn("cell", F.explode(h3_disk("h3_r7"))).alias("b")
    joined = a.join(
        b,
        F.expr(f"""
            a.h3_r7 = b.cell AND a.source = b.source AND sign(b.mmsi - a.mmsi) = 1
            AND b.ts BETWEEN a.ts - INTERVAL {TIME_TOLERANCE} AND a.ts + INTERVAL {TIME_TOLERANCE}
        """),
    )
    dist = haversine_cols_nm(F.col("a.lat"), F.col("a.lon"), F.col("b.lat"), F.col("b.lon"))
    return (
        joined.withColumn("dist_nm", dist)
        .filter(F.col("dist_nm") <= MAX_DIST_NM)
        .select(
            F.col("a.mmsi").alias("mmsi_a"), F.col("b.mmsi").alias("mmsi_b"),
            F.col("a.source").alias("source"), F.greatest("a.ts", "b.ts").alias("obs_ts"),
            "dist_nm",
            ((F.col("a.lat") + F.col("b.lat")) / 2).alias("lat"),
            ((F.col("a.lon") + F.col("b.lon")) / 2).alias("lon"),
            F.col("a.ship_name").alias("name_a"), F.col("b.ship_name").alias("name_b"),
            F.col("a.flag").alias("flag_a"), F.col("b.flag").alias("flag_b"),
            F.col("a.sog").alias("sog_a"), F.col("b.sog").alias("sog_b"),
            F.least("a.dist_port_nm", "b.dist_port_nm").alias("dist_port_nm"),
        )
    )


def summarize(pairs: DataFrame) -> DataFrame:
    """Une ligne par rencontre dans le micro-lot : première et dernière observation, distance minimale.

    Un lot normal couvre 30 s, mais un lot de rattrapage (après une panne) peut couvrir des heures :
    on coupe donc en sessions dès que MERGE_GAP_S s'écoulent sans observation de la paire.
    """
    pair = Window.partitionBy("mmsi_a", "mmsi_b", "source").orderBy("obs_ts")
    silence_s = F.unix_timestamp("obs_ts") - F.unix_timestamp(F.lag("obs_ts").over(pair))
    sessions = (
        pairs.withColumn("is_new", F.coalesce((silence_s > MERGE_GAP_S).cast("int"), F.lit(0)))
        .withColumn("session", F.sum("is_new").over(pair))
    )
    return sessions.groupBy("mmsi_a", "mmsi_b", "source", "session").agg(
        F.min("obs_ts").alias("first_ts"), F.max("obs_ts").alias("last_ts"),
        F.min("dist_nm").alias("min_dist_nm"), F.avg("lat").alias("lat"), F.avg("lon").alias("lon"),
        F.first("name_a", ignorenulls=True).alias("name_a"),
        F.first("name_b", ignorenulls=True).alias("name_b"),
        F.first("flag_a", ignorenulls=True).alias("flag_a"),
        F.first("flag_b", ignorenulls=True).alias("flag_b"),
        F.greatest(F.max("sog_a"), F.max("sog_b")).alias("max_sog"),
        F.min("dist_port_nm").alias("dist_port_nm"),
    ).drop("session")
