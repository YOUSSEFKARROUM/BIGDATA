"""Écriture et qualification des coupures de balise dans la table `gaps`.

Une coupure n'est suspecte que si le récepteur *pouvait* entendre le navire. Quatre verdicts :

- panne_reception : au moins 3 navires (et au moins 25 % des navires actifs) se taisent à
  ±3 min les uns des autres dans un rayon de 40 NM. C'est la station ou le flux qui est tombé,
  pas une flotte qui éteint ses balises en même temps. Même verdict si nous n'avons pas écouté
  assez longtemps : le silence ne compte que pendant que le flux, tous navires confondus, arrive.
- couverture_inconnue : aucun autre navire n'a été entendu à moins de 20 NM pendant le silence,
  ou bien les navires en route sont mal reçus à cet endroit (zone d'ombre). On ne conclut pas.
- silence_a_l_arret : navire immobile, loin d'un port, dont les voisins sont entendus. Signal
  faible (attente, entretien), utile surtout s'il coïncide avec une rencontre.
- suspecte : navire en route, les voisins continuent d'être entendus, seul ce navire se tait.

La qualification est recalculée pour toutes les coupures proches dans le temps de celles du
lot : une panne dont les disparitions arrivent sur deux micro-lots est reconnue au second.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .gaps import MIN_SOG_KN
from .sinks import DbConfig

SIMULTANEOUS_WINDOW_MIN = 3
OUTAGE_RADIUS_M = 40 * 1852
NEIGHBOR_RADIUS_M = 20 * 1852
OUTAGE_MIN_VESSELS = 3
OUTAGE_MIN_SHARE = 0.25
LISTEN_BUCKET_MIN = 2            # le flux « arrive » si un message au moins est reçu dans la tranche
SHADOW_RADIUS_M = 5 * 1852
SHADOW_HISTORY = "6 hours"       # réception observée avant la coupure
SHADOW_MIN_EVIDENCE_S = 600      # temps de navigation d'autres navires nécessaire pour juger la zone
SHADOW_COVERAGE = 0.5            # moins de la moitié de ce temps couverte : zone d'ombre
HEARD_AFTER_S = 210              # un message couvre au plus 3 min 30 (3 min au mouillage)
UNDER_WAY_KN = 3

_COLUMNS = ("mmsi, start_ts, source, ship_name, flag, start_lat, start_lon, start_sog, start_port, "
            "start_dist_port_nm, end_ts, end_lat, end_lon, duration_s, distance_nm, implied_speed_kn")

# Une réapparition et une disparition de la même coupure peuvent être dans le même lot :
# on garde la réapparition, plus complète.
_UPSERT = f"""
INSERT INTO gaps ({_COLUMNS}, status, closed_ts)
SELECT DISTINCT ON (mmsi, start_ts) {_COLUMNS},
       CASE WHEN end_ts IS NULL THEN 'en_cours' ELSE 'terminee' END,
       CASE WHEN end_ts IS NOT NULL THEN now() END
FROM gaps_staging
ORDER BY mmsi, start_ts, (end_ts IS NULL)
ON CONFLICT (mmsi, start_ts) DO UPDATE SET
    end_ts           = coalesce(EXCLUDED.end_ts, gaps.end_ts),
    end_lat          = coalesce(EXCLUDED.end_lat, gaps.end_lat),
    end_lon          = coalesce(EXCLUDED.end_lon, gaps.end_lon),
    duration_s       = coalesce(EXCLUDED.duration_s, gaps.duration_s),
    distance_nm      = coalesce(EXCLUDED.distance_nm, gaps.distance_nm),
    implied_speed_kn = coalesce(EXCLUDED.implied_speed_kn, gaps.implied_speed_kn),
    status           = CASE WHEN coalesce(EXCLUDED.end_ts, gaps.end_ts) IS NULL THEN 'en_cours' ELSE 'terminee' END,
    closed_ts        = coalesce(gaps.closed_ts, EXCLUDED.closed_ts)
"""

_CLASSIFY = f"""
WITH bounds AS (
    SELECT min(start_ts) - interval '{SIMULTANEOUS_WINDOW_MIN} minutes' AS lo,
           max(start_ts) + interval '{SIMULTANEOUS_WINDOW_MIN} minutes' AS hi
    FROM gaps_staging
),
target AS (
    SELECT g.mmsi, g.start_ts, g.end_ts, g.source,
           ST_SetSRID(ST_MakePoint(g.start_lon, g.start_lat), 4326)::geography AS pt
    FROM gaps g, bounds b
    WHERE g.start_ts BETWEEN b.lo AND b.hi
       OR (g.status = 'en_cours' AND g.verdict = 'panne_reception'
           AND g.start_ts BETWEEN b.lo - interval '{SHADOW_HISTORY}' AND b.lo)
),
period AS (
    SELECT min(start_ts) AS lo, max(start_ts) AS hi FROM target
),
listening AS MATERIALIZED (
    SELECT DISTINCT p.source, time_bucket('{LISTEN_BUCKET_MIN} minutes', p.ts) AS bucket
    FROM positions p, period WHERE p.ts >= period.lo
),
legs AS MATERIALIZED (
    SELECT p.source, p.mmsi, p.ts, p.sog, p.geom,
           least(extract(epoch FROM lead(p.ts) OVER (PARTITION BY p.source, p.mmsi ORDER BY p.ts) - p.ts), 3600) AS dt
    FROM positions p, period
    WHERE p.ts BETWEEN period.lo - interval '{SHADOW_HISTORY}' AND period.hi + interval '1 hour'
),
scored AS (
    SELECT t.mmsi, t.start_ts,
        (SELECT count(*) FROM gaps o
          WHERE o.source = t.source
            AND o.start_ts BETWEEN t.start_ts - interval '{SIMULTANEOUS_WINDOW_MIN} minutes'
                               AND t.start_ts + interval '{SIMULTANEOUS_WINDOW_MIN} minutes'
            AND ST_DWithin(ST_SetSRID(ST_MakePoint(o.start_lon, o.start_lat), 4326)::geography,
                           t.pt, {OUTAGE_RADIUS_M})) AS simultaneous,
        (SELECT count(DISTINCT p.mmsi) FROM positions p
          WHERE p.source = t.source
            AND p.ts BETWEEN t.start_ts - interval '10 minutes' AND t.start_ts
            AND ST_DWithin(p.geom::geography, t.pt, {OUTAGE_RADIUS_M})) AS active_nearby,
        (SELECT count(DISTINCT p.mmsi) FROM positions p
          WHERE p.source = t.source AND p.mmsi <> t.mmsi
            AND p.ts > t.start_ts + interval '2 minutes'
            AND p.ts <= t.start_ts + %(gap_minutes)s * interval '1 minute'
            AND ST_DWithin(p.geom::geography, t.pt, {NEIGHBOR_RADIUS_M})) AS neighbors_heard,
        (SELECT count(*) * {LISTEN_BUCKET_MIN} FROM listening l
          WHERE l.source = t.source
            AND l.bucket BETWEEN t.start_ts AND coalesce(t.end_ts, 'infinity')) AS listened_min,
        (SELECT CASE WHEN sum(l.dt) >= {SHADOW_MIN_EVIDENCE_S}
                     THEN sum(least(l.dt, {HEARD_AFTER_S})) / sum(l.dt) END
           FROM legs l
          WHERE l.source = t.source AND l.mmsi <> t.mmsi AND l.sog > {UNDER_WAY_KN}
            AND l.ts BETWEEN t.start_ts - interval '{SHADOW_HISTORY}' AND t.start_ts + interval '1 hour'
            AND ST_DWithin(l.geom::geography, t.pt, {SHADOW_RADIUS_M})) AS local_coverage
    FROM target t
)
UPDATE gaps g SET
    simultaneous    = s.simultaneous,
    active_nearby   = s.active_nearby,
    neighbors_heard = s.neighbors_heard,
    listened_min    = s.listened_min,
    local_coverage  = s.local_coverage,
    verdict = CASE
        WHEN s.simultaneous >= greatest({OUTAGE_MIN_VESSELS}, ceil({OUTAGE_MIN_SHARE} * s.active_nearby))
            THEN 'panne_reception'
        WHEN s.listened_min < %(gap_minutes)s - {LISTEN_BUCKET_MIN} THEN 'panne_reception'
        WHEN s.neighbors_heard = 0 OR s.local_coverage < {SHADOW_COVERAGE} THEN 'couverture_inconnue'
        WHEN g.start_sog <= {MIN_SOG_KN} THEN 'silence_a_l_arret'
        ELSE 'suspecte'
    END
FROM scored s
WHERE g.mmsi = s.mmsi AND g.start_ts = s.start_ts
"""

_SUMMARY = """
SELECT g.verdict, count(*) FROM gaps g
JOIN (SELECT DISTINCT mmsi, start_ts FROM gaps_staging) s USING (mmsi, start_ts)
GROUP BY g.verdict
"""


def to_staging(events: DataFrame, batch_id: int) -> DataFrame:
    """Événements de l'état Spark (temps en ms) → colonnes de gaps_staging."""
    return (
        events.withColumn("start_ts", F.timestamp_millis("start_ts_ms"))
        .withColumn("end_ts", F.timestamp_millis("end_ts_ms"))
        .drop("start_ts_ms", "end_ts_ms")
        .withColumn("batch_id", F.lit(batch_id).cast("long"))
    )


def merge(conn, gap_minutes: float) -> dict[str, int]:
    """Fusionne gaps_staging dans gaps puis requalifie, dans la transaction de l'appelant.
    Retourne le nombre de coupures du lot par verdict."""
    conn.execute(_UPSERT)
    conn.execute(_CLASSIFY, {"gap_minutes": gap_minutes})
    return {verdict: n for verdict, n in conn.execute(_SUMMARY).fetchall()}


def write(events: DataFrame, db: DbConfig, batch_id: int, gap_minutes: float) -> dict[str, int]:
    with db.connect() as conn:
        conn.execute("TRUNCATE gaps_staging")
    (
        to_staging(events, batch_id).write.format("jdbc")
        .option("url", db.jdbc_url)
        .option("dbtable", "gaps_staging")
        .option("user", db.user)
        .option("password", db.password)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )
    with db.connect() as conn, conn.transaction():
        return merge(conn, gap_minutes)
