"""Registre des navires : fiches statiques AIS (ais.static) → table vessels + changements d'identité.

Pour chaque micro-lot :
  1. on ne garde que la fiche la plus récente de chaque MMSI ;
  2. on écarte les dimensions absurdes et on classe le navire (pêche, cargo, pétrolier…) ;
  3. en base, dans une seule transaction : on enregistre les changements d'identité (nom, type,
     indicatif, IMO) par rapport à la fiche connue, puis on met la fiche à jour.
"""

from __future__ import annotations

from functools import lru_cache

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .cleaning import MMSI_MAX, MMSI_MIN
from .sinks import DbConfig

STATIC_SCHEMA = T.StructType([
    T.StructField("mmsi", T.LongType()),
    T.StructField("ts_ms", T.LongType()),
    T.StructField("ingest_ms", T.LongType()),
    T.StructField("source", T.StringType()),
    T.StructField("name", T.StringType()),
    T.StructField("ship_type", T.IntegerType()),
    T.StructField("imo", T.LongType()),
    T.StructField("callsign", T.StringType()),
    T.StructField("destination", T.StringType()),
    T.StructField("length_m", T.DoubleType()),
    T.StructField("width_m", T.DoubleType()),
    T.StructField("draught_m", T.DoubleType()),
])

# Plage des MID attribués aux pays par l'UIT. Hors plage : MMSI fantaisiste ou mal configuré.
MID_MIN, MID_MAX = 201, 775
LIMITS = {"length_m": (1, 500), "width_m": (1, 80), "draught_m": (0.1, 30)}

STAGING_COLUMNS = [
    "mmsi", "source", "name", "ship_type", "category", "imo", "callsign", "destination",
    "length_m", "width_m", "draught_m", "mid", "mid_valid", "static_ts",
]

# (catégorie, codes de type AIS) selon la recommandation UIT-R M.1371
CATEGORIES: list[tuple[str, list[int]]] = [
    ("pêche", [30]),
    ("cargo", list(range(70, 80))),
    ("pétrolier / citerne", list(range(80, 90))),
    ("passagers", list(range(60, 70))),
    ("grande vitesse", list(range(40, 50))),
    ("remorquage / servitude", [31, 32, 33, 52, 53, 54]),
    ("plaisance / voile", [36, 37]),
    ("autorités / secours", [35, 50, 51, 55, 58]),
]


@lru_cache(maxsize=1)
def _category() -> Column:
    code = F.col("ship_type")
    expr = F.when(code.isNull() | (code == 0), F.lit("inconnu"))
    for name, codes in CATEGORIES:
        expr = expr.when(code.isin(codes), F.lit(name))
    return expr.otherwise(F.lit("autre"))


def _within(name: str) -> Column:
    low, high = LIMITS[name]
    return F.when(F.col(name).between(low, high), F.col(name))


def parse_kafka(df: DataFrame) -> DataFrame:
    return df.select(F.from_json(F.col("value").cast("string"), STATIC_SCHEMA).alias("s")).select("s.*")


def prepare(static: DataFrame) -> DataFrame:
    """Fiches statiques d'un micro-lot → une ligne par MMSI (la plus récente), nettoyée et classée."""
    latest = Window.partitionBy("mmsi").orderBy(F.col("ts_ms").desc())
    mid = (F.col("mmsi") / 1_000_000).cast("int")
    return (
        static.filter(F.col("mmsi").between(MMSI_MIN, MMSI_MAX) & F.col("ts_ms").isNotNull())
        .withColumn("_rank", F.row_number().over(latest))
        .filter("_rank = 1")
        .withColumns({
            "length_m": _within("length_m"),
            "width_m": _within("width_m"),
            "draught_m": _within("draught_m"),
            "imo": F.when(F.col("imo").between(1_000_000, 9_999_999), F.col("imo")),  # IMO = 7 chiffres
            "category": _category(),
            "mid": mid,
            "mid_valid": mid.between(MID_MIN, MID_MAX),
            "source": F.coalesce(F.col("source"), F.lit("live")),
            "static_ts": F.timestamp_millis(F.col("ts_ms")),
        })
        .select(*STAGING_COLUMNS)
    )


# --------------------------------------------------------------------------- base de données

_RECORD_CHANGES = """
INSERT INTO vessel_identity_changes (ts, mmsi, source, field, old_value, new_value)
SELECT s.static_ts, s.mmsi, s.source, f.field, f.old_value, f.new_value
FROM vessels_staging s
JOIN vessels v USING (mmsi)
CROSS JOIN LATERAL (VALUES
    ('name',      v.name,               s.name),
    ('ship_type', v.ship_type::text,    s.ship_type::text),
    ('callsign',  v.callsign,           s.callsign),
    ('imo',       v.imo::text,          s.imo::text)
) AS f(field, old_value, new_value)
WHERE s.static_ts > v.last_static_ts
  AND f.old_value IS NOT NULL AND f.new_value IS NOT NULL
  AND f.old_value <> f.new_value
ON CONFLICT (mmsi, ts, field) DO NOTHING
"""

# Une valeur absente dans la nouvelle fiche (NULL) ne remplace pas une valeur connue :
# les navires de classe B envoient leur nom et leur type dans deux messages séparés.
_UPSERT = """
INSERT INTO vessels (mmsi, source, name, ship_type, category, imo, callsign, destination,
                     length_m, width_m, draught_m, mid, mid_valid, first_static_ts, last_static_ts)
SELECT mmsi, source, name, ship_type, category, imo, callsign, destination,
       length_m, width_m, draught_m, mid, mid_valid, static_ts, static_ts
FROM vessels_staging
ON CONFLICT (mmsi) DO UPDATE SET
    source         = EXCLUDED.source,
    name           = coalesce(EXCLUDED.name, vessels.name),
    ship_type      = coalesce(EXCLUDED.ship_type, vessels.ship_type),
    category       = CASE WHEN EXCLUDED.ship_type IS NULL THEN vessels.category ELSE EXCLUDED.category END,
    imo            = coalesce(EXCLUDED.imo, vessels.imo),
    callsign       = coalesce(EXCLUDED.callsign, vessels.callsign),
    destination    = coalesce(EXCLUDED.destination, vessels.destination),
    length_m       = coalesce(EXCLUDED.length_m, vessels.length_m),
    width_m        = coalesce(EXCLUDED.width_m, vessels.width_m),
    draught_m      = coalesce(EXCLUDED.draught_m, vessels.draught_m),
    last_static_ts = EXCLUDED.last_static_ts,
    updated_ts     = now()
WHERE EXCLUDED.last_static_ts > vessels.last_static_ts
"""

# Nombre d'événements de changement (un événement peut toucher plusieurs champs à la fois).
_COUNT_CHANGES = """
UPDATE vessels v SET identity_changes = c.n
FROM (SELECT mmsi, count(DISTINCT ts) AS n FROM vessel_identity_changes
      WHERE mmsi IN (SELECT mmsi FROM vessels_staging) GROUP BY mmsi) c
WHERE v.mmsi = c.mmsi AND v.identity_changes <> c.n
"""


def write(prepared: DataFrame, db: DbConfig, batch_id: int) -> tuple[int, int]:
    """Écrit le micro-lot. Retourne (fiches insérées ou mises à jour, changements d'identité)."""
    with db.connect() as conn:
        conn.execute("TRUNCATE vessels_staging")
    (
        prepared.withColumn("batch_id", F.lit(batch_id).cast("long"))
        .write.format("jdbc")
        .option("url", db.jdbc_url)
        .option("dbtable", "vessels_staging")
        .option("user", db.user)
        .option("password", db.password)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )
    with db.connect() as conn, conn.transaction():
        return merge(conn)


def merge(conn) -> tuple[int, int]:
    """Fusionne vessels_staging dans le registre, dans la transaction de l'appelant.
    Séparé de write() pour être testé directement contre PostgreSQL."""
    changes = conn.execute(_RECORD_CHANGES).rowcount   # avant la mise à jour : compare à l'ancienne fiche
    upserted = conn.execute(_UPSERT).rowcount
    conn.execute(_COUNT_CHANGES)
    return upserted, changes
