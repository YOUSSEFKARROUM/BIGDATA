-- Jours 8-9 : positions impossibles et trajectoires anormales (détecteur [4]).
-- Idempotent : peut être rejoué sur une base existante.

-- Un événement par saut de position ou par fenêtre de 30 min jugée anormale.
CREATE TABLE IF NOT EXISTS anomaly_events (
    mmsi         bigint           NOT NULL,
    kind         text             NOT NULL,   -- saut | fenetre
    ts           timestamptz      NOT NULL,
    source       text             NOT NULL,
    ship_name    text,
    flag         text,
    lat          double precision NOT NULL,
    lon          double precision NOT NULL,
    from_lat     double precision,            -- saut : position précédente
    from_lon     double precision,
    distance_nm  double precision,
    speed_kn     double precision,            -- vitesse qu'il aurait fallu
    elapsed_s    double precision,
    returned     boolean,                     -- retour sur la piste d'avant le saut
    score        double precision,            -- fenêtre : score de l'Isolation Forest
    threshold    double precision,
    reason       text,
    features     jsonb,
    detected_ts  timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (mmsi, kind, ts, source)
);
CREATE INDEX IF NOT EXISTS anomaly_events_ts ON anomaly_events (ts DESC);

-- Épisodes : événements de même nature d'un navire, séparés de moins de 30 min.
CREATE OR REPLACE VIEW anomaly_episodes AS
WITH marked AS (
    SELECT *, CASE WHEN ts - lag(ts) OVER w <= interval '30 minutes' THEN 0 ELSE 1 END AS is_new
    FROM anomaly_events WINDOW w AS (PARTITION BY mmsi, source, kind ORDER BY ts)
), numbered AS (
    SELECT *, sum(is_new) OVER (PARTITION BY mmsi, source, kind ORDER BY ts) AS episode FROM marked
)
SELECT mmsi, source, kind, min(ts) AS start_ts, max(ts) AS end_ts, count(*) AS events,
       count(*) FILTER (WHERE returned) AS returns,
       (array_agg(ship_name ORDER BY ts DESC) FILTER (WHERE ship_name IS NOT NULL))[1] AS ship_name,
       max(flag) AS flag, max(distance_nm) AS max_distance_nm, max(speed_kn) AS max_speed_kn,
       max(score) AS max_score, (array_agg(reason ORDER BY score DESC NULLS LAST))[1] AS reason,
       (array_agg(coalesce(from_lat, lat) ORDER BY ts))[1] AS lat,
       (array_agg(coalesce(from_lon, lon) ORDER BY ts))[1] AS lon
FROM numbered GROUP BY mmsi, source, kind, episode;

-- Verdicts. Un saut ne prouve pas une fraude : quand plusieurs navires sautent au même moment dans
-- la même région, la cause probable est un brouillage GPS qui les touche tous.
CREATE OR REPLACE VIEW anomalies AS
SELECT e.*, n.others AS other_ships_jumping,
    CASE
        WHEN kind = 'fenetre' AND events >= 2 THEN 'trajectoire_anormale'
        WHEN kind = 'fenetre' THEN 'a_surveiller'
        -- deux pistes stables entre lesquelles la position alterne : deux émetteurs, un seul MMSI
        WHEN returns >= 4 AND returns >= 0.75 * events AND max_distance_nm >= 5 THEN 'mmsi_partage'
        WHEN n.others >= 2 THEN 'brouillage_gps_probable'
        WHEN events = 2 AND returns = 1 AND end_ts - start_ts <= interval '2 minutes' THEN 'point_aberrant'
        WHEN events >= 3 THEN 'positions_incoherentes'   -- récepteur GPS du navire brouillé ou défaillant
        ELSE 'saut_position'
    END AS verdict
FROM anomaly_episodes e
CROSS JOIN LATERAL (
    SELECT count(DISTINCT o.mmsi) AS others FROM anomaly_events o
    WHERE e.kind = 'saut' AND o.kind = 'saut' AND o.source = e.source AND o.mmsi <> e.mmsi
      AND o.ts BETWEEN e.start_ts - interval '10 minutes' AND e.end_ts + interval '10 minutes'
      AND ST_DistanceSphere(ST_MakePoint(o.from_lon, o.from_lat), ST_MakePoint(e.lon, e.lat)) <= 30 * 1852
) n;

GRANT SELECT ON anomaly_events, anomaly_episodes, anomalies TO grafana;
