-- Jour 3 : registre des navires (fiches statiques AIS) et changements d'identité.
-- Sur une base existante, appliquer une fois :
--   docker exec -i timescaledb psql -U darkfleet -d darkfleet < db/init/03-vessels.sql

-- Dernière fiche connue de chaque navire ------------------------------------------------
CREATE TABLE IF NOT EXISTS vessels (
    mmsi             bigint PRIMARY KEY,
    source           text        NOT NULL,
    name             text,
    ship_type        integer,                 -- code AIS (0-99)
    category         text        NOT NULL,    -- pêche, cargo, pétrolier, passagers…
    imo              bigint,
    callsign         text,
    destination      text,
    length_m         double precision,
    width_m          double precision,
    draught_m        double precision,
    mid              integer,
    mid_valid        boolean     NOT NULL,    -- MID dans la plage attribuée par l'UIT (201-775)
    first_static_ts  timestamptz NOT NULL,
    last_static_ts   timestamptz NOT NULL,
    identity_changes integer     NOT NULL DEFAULT 0,
    updated_ts       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS vessels_category ON vessels (category);

-- Historique des changements d'identité (nom, type, indicatif, numéro IMO) ----------------
-- Un navire qui change souvent d'identité sous le même MMSI est un indicateur classique
-- de la « flotte fantôme » (dissimulation d'un navire sous sanction ou d'un pêcheur INN).
CREATE TABLE IF NOT EXISTS vessel_identity_changes (
    id         bigserial PRIMARY KEY,
    ts         timestamptz NOT NULL,          -- heure de la fiche qui révèle le changement
    mmsi       bigint      NOT NULL,
    source     text        NOT NULL,
    field      text        NOT NULL,          -- name | ship_type | callsign | imo
    old_value  text,
    new_value  text,
    UNIQUE (mmsi, ts, field)                  -- idempotent si un micro-lot est retraité
);
CREATE INDEX IF NOT EXISTS vessel_identity_changes_ts ON vessel_identity_changes (ts DESC);

-- Table tampon du micro-lot Spark ---------------------------------------------------------
CREATE UNLOGGED TABLE IF NOT EXISTS vessels_staging (
    mmsi         bigint      NOT NULL,
    source       text        NOT NULL,
    name         text,
    ship_type    integer,
    category     text        NOT NULL,
    imo          bigint,
    callsign     text,
    destination  text,
    length_m     double precision,
    width_m      double precision,
    draught_m    double precision,
    mid          integer,
    mid_valid    boolean     NOT NULL,
    static_ts    timestamptz NOT NULL,
    batch_id     bigint      NOT NULL
);

-- Positions enrichies de la fiche du navire (pour la carte) --------------------------------
CREATE OR REPLACE VIEW vessels_last_enriched AS
SELECT p.*, coalesce(v.category, 'inconnu') AS category, v.length_m, v.destination,
       v.identity_changes, v.mid_valid
FROM vessels_last p
LEFT JOIN vessels v USING (mmsi);

GRANT SELECT ON vessels, vessel_identity_changes, vessels_last_enriched TO grafana;
