"""Regroupement des observations de proximité en épisodes de rencontre (table `encounters`).

Chaque micro-lot apporte, par paire, la première et la dernière observation du lot. En SQL :
1. on prolonge l'épisode de la paire, même déjà clos, si les observations se suivent (écart ≤ 10 min) ;
2. sinon on ouvre un nouvel épisode ;
3. on clôt les épisodes sans nouvelle observation depuis 10 min ;
4. on qualifie chaque épisode touché :
   - peche_en_paire : deux navires de pêche (chalutage en bœuf, normal) ;
   - navire_de_service : l'un des deux est un remorqueur, un pilote ou une autorité (normal) ;
   - navires_voisins : jamais à moins de 300 m, deux navires ancrés dans la même zone d'attente ;
   - transbordement_suspect : au moins ENCOUNTER_MIN_MINUTES côte à côte, en mer ;
   - transbordement_sombre : l'un des deux a coupé sa balise autour de la rencontre (table gaps),
     le schéma classique du transbordement clandestin ;
   - rencontre_breve : en dessous de cette durée.

Toutes les étapes sont idempotentes : un lot retraité après une panne ne crée ni doublon ni
durée gonflée (les bornes sont des min/max, pas des sommes).
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .encounters import MERGE_GAP_S
from .sinks import DbConfig

MERGE_GAP = f"interval '{MERGE_GAP_S} seconds'"
FISHING = "pêche"
SERVICE = "('remorquage / servitude', 'autorités / secours')"   # remorqueur, pilote, garde-côtes…
ALONGSIDE_NM = 0.162             # 300 m : bord à bord, compte tenu de l'écart entre les antennes GPS

_MATCH = f"""
    e.mmsi_a = s.mmsi_a AND e.mmsi_b = s.mmsi_b AND e.source = s.source
    AND s.first_ts <= e.end_ts + {MERGE_GAP} AND s.last_ts >= e.start_ts - {MERGE_GAP}
"""

_EXTEND = f"""
UPDATE encounters e SET
    status       = 'en_cours',       -- rouvert si besoin ; _CLOSE tranche juste après
    start_ts     = least(e.start_ts, s.first_ts),
    end_ts       = greatest(e.end_ts, s.last_ts),
    min_dist_nm  = least(e.min_dist_nm, s.min_dist_nm),
    max_sog      = greatest(e.max_sog, s.max_sog),
    dist_port_nm = least(e.dist_port_nm, s.dist_port_nm),
    updated_ts   = now()
FROM (SELECT e.id, min(s.first_ts) AS first_ts, max(s.last_ts) AS last_ts,
             min(s.min_dist_nm) AS min_dist_nm, max(s.max_sog) AS max_sog,
             min(s.dist_port_nm) AS dist_port_nm
      FROM encounters e JOIN encounters_staging s ON {_MATCH}
      GROUP BY e.id) s
WHERE e.id = s.id
"""

_OPEN = f"""
INSERT INTO encounters (mmsi_a, mmsi_b, source, start_ts, end_ts, min_dist_nm, lat, lon,
                        name_a, name_b, flag_a, flag_b, max_sog, dist_port_nm, status, verdict)
SELECT s.mmsi_a, s.mmsi_b, s.source, s.first_ts, s.last_ts, s.min_dist_nm, s.lat, s.lon,
       s.name_a, s.name_b, s.flag_a, s.flag_b, s.max_sog, s.dist_port_nm, 'en_cours', 'rencontre_breve'
FROM encounters_staging s
WHERE NOT EXISTS (SELECT 1 FROM encounters e WHERE {_MATCH})
"""

# Clôture : plus d'observation depuis 10 min, en temps d'événement de la même source
# (heure de la dernière position reçue, et non l'horloge du serveur : compatible avec un replay).
_CLOSE = f"""
UPDATE encounters e SET status = 'terminee', updated_ts = now()
FROM (SELECT source, max(ts) AS latest FROM positions
      -- max(ts) global : lu sur l'index temporel de l'hypertable, puis une heure seulement à parcourir
      WHERE ts > (SELECT max(ts) FROM positions) - interval '1 hour' GROUP BY source) p
WHERE e.status = 'en_cours' AND e.source = p.source AND e.end_ts < p.latest - {MERGE_GAP}
"""

# Requalification pendant 1 h après la dernière mise à jour : la coupure de balise d'un des deux
# navires n'est connue qu'environ 18 min après son début (seuil de 15 min + watermark).
_QUALIFY = f"""
WITH touched AS (
    SELECT e.id, va.category AS category_a, vb.category AS category_b,
           EXISTS (SELECT 1 FROM gaps g
                   WHERE g.mmsi IN (e.mmsi_a, e.mmsi_b) AND g.source = e.source
                     AND g.start_ts BETWEEN e.start_ts - interval '1 hour' AND e.end_ts + interval '30 minutes'
                     AND g.verdict IS DISTINCT FROM 'panne_reception') AS dark,
           e.end_ts - e.start_ts AS duration, e.min_dist_nm
    FROM encounters e
    LEFT JOIN vessels va ON va.mmsi = e.mmsi_a
    LEFT JOIN vessels vb ON vb.mmsi = e.mmsi_b
    WHERE e.status = 'en_cours' OR e.updated_ts > now() - interval '1 hour'
)
UPDATE encounters e SET
    category_a = t.category_a,
    category_b = t.category_b,
    dark_involved = t.dark,
    verdict = CASE
        WHEN t.category_a = '{FISHING}' AND t.category_b = '{FISHING}' THEN 'peche_en_paire'
        WHEN t.category_a IN {SERVICE} OR t.category_b IN {SERVICE} THEN 'navire_de_service'
        WHEN t.min_dist_nm > {ALONGSIDE_NM} THEN 'navires_voisins'
        WHEN t.dark THEN 'transbordement_sombre'
        WHEN t.duration >= %(min_minutes)s * interval '1 minute' THEN 'transbordement_suspect'
        ELSE 'rencontre_breve'
    END
FROM touched t
WHERE e.id = t.id
"""
_SUMMARY = """
SELECT verdict, count(*) FROM encounters
WHERE status = 'en_cours' OR updated_ts > now() - interval '1 hour'
GROUP BY verdict
"""


def merge(conn, min_minutes: float) -> dict[str, int]:
    """Fusionne encounters_staging dans encounters, dans la transaction de l'appelant.
    Retourne le nombre d'épisodes en cours ou modifiés, par verdict."""
    conn.execute(_EXTEND)
    conn.execute(_OPEN)
    conn.execute(_CLOSE)
    conn.execute(_QUALIFY, {"min_minutes": min_minutes})
    return {verdict: n for verdict, n in conn.execute(_SUMMARY).fetchall()}


def write(summary: DataFrame, db: DbConfig, batch_id: int, min_minutes: float) -> dict[str, int]:
    with db.connect() as conn:
        conn.execute("TRUNCATE encounters_staging")
    (
        summary.withColumn("batch_id", F.lit(batch_id).cast("long"))
        .write.format("jdbc")
        .option("url", db.jdbc_url)
        .option("dbtable", "encounters_staging")
        .option("user", db.user)
        .option("password", db.password)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )
    with db.connect() as conn, conn.transaction():
        return merge(conn, min_minutes)


def close_only(db: DbConfig, min_minutes: float) -> None:
    """Micro-lot sans observation : on clôt et requalifie quand même les épisodes."""
    with db.connect() as conn, conn.transaction():
        conn.execute("TRUNCATE encounters_staging")
        merge(conn, min_minutes)
