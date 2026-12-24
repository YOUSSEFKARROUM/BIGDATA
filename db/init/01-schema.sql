-- Dark Fleet, golfe de Finlande : schéma de la base (TimescaleDB + PostGIS)
-- Exécuté une seule fois, à la création du volume de données.

CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS postgis;

-- Positions nettoyées et enrichies par Spark ------------------------------------------
CREATE TABLE positions (
    ts             timestamptz      NOT NULL,   -- heure de l'observation (récepteur AIS)
    mmsi           bigint           NOT NULL,
    source         text             NOT NULL,   -- live | replay | sim
    ais_class      char(1),
    lat            double precision NOT NULL,
    lon            double precision NOT NULL,
    sog            double precision,            -- nœuds (NULL si non disponible)
    cog            double precision,            -- degrés
    heading        integer,
    nav_status     integer,
    ship_name      text,
    mid            integer,                     -- 3 premiers chiffres du MMSI
    flag           text,                        -- pays du pavillon
    h3_r7          text,                        -- cellule H3 ~5 km² (couverture, trafic)
    h3_r9          text,                        -- cellule H3 ~0,1 km² (rencontres)
    nearest_port   text,
    dist_port_nm   double precision,            -- milles nautiques
    ingest_ts      timestamptz      NOT NULL,   -- réception par le producer
    processed_ts   timestamptz      NOT NULL,   -- écriture par Spark
    geom           geometry(Point, 4326) GENERATED ALWAYS AS (ST_SetSRID(ST_MakePoint(lon, lat), 4326)) STORED,
    UNIQUE (mmsi, ts)                           -- rend l'écriture idempotente (rejeu, redémarrage)
);
SELECT create_hypertable('positions', by_range('ts', INTERVAL '1 day'));
CREATE INDEX positions_mmsi_ts ON positions (mmsi, ts DESC);
CREATE INDEX positions_geom ON positions USING gist (geom);
CREATE INDEX positions_h3_r7 ON positions (h3_r7, ts DESC);

ALTER TABLE positions SET (timescaledb.compress, timescaledb.compress_segmentby = 'mmsi');
SELECT add_compression_policy('positions', INTERVAL '3 days');

-- Table tampon : chaque micro-lot Spark y est écrit, puis fusionné dans positions
-- avec ON CONFLICT DO NOTHING (les doublons sont ainsi comptés et écartés).
CREATE UNLOGGED TABLE positions_staging (LIKE positions INCLUDING DEFAULTS EXCLUDING GENERATED);
ALTER TABLE positions_staging DROP COLUMN geom;
ALTER TABLE positions_staging ADD COLUMN batch_id bigint NOT NULL;

-- Qualité des données : une ligne par micro-lot ----------------------------------------
CREATE TABLE etl_quality (
    id                bigserial   PRIMARY KEY,
    batch_id          bigint      NOT NULL,   -- numéro du micro-lot Spark (repart de 0 si le checkpoint est effacé)
    ts                timestamptz NOT NULL DEFAULT now(),
    received          integer     NOT NULL,   -- messages lus dans Kafka
    kept              integer     NOT NULL,   -- insérés dans positions
    duplicates        integer     NOT NULL,
    bad_mmsi          integer     NOT NULL,
    bad_position      integer     NOT NULL,   -- (0,0), lat 91, lon 181, hors bornes
    out_of_zone       integer     NOT NULL,
    bad_time          integer     NOT NULL,   -- futur ou trop ancien
    sog_unavailable   integer     NOT NULL,   -- 102.3 → NULL
    heading_unavailable integer   NOT NULL,   -- 511 → NULL
    cog_unavailable   integer     NOT NULL,   -- 360 → NULL
    duration_ms       integer     NOT NULL
);
CREATE INDEX etl_quality_ts ON etl_quality (ts DESC);

-- Vue pratique : dernière position connue de chaque navire ----------------------------
CREATE VIEW vessels_last AS
SELECT DISTINCT ON (mmsi) *
FROM positions
WHERE ts > now() - INTERVAL '30 minutes'
ORDER BY mmsi, ts DESC;
