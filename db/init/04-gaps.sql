-- Jour 4 : coupures de balise AIS (détecteur [2]).
-- Idempotent : peut être rejoué sur une base existante.

-- Une ligne par coupure, identifiée par (navire, dernière position avant le silence).
-- Elle est créée « en_cours » quand le silence dépasse le seuil, puis « terminee » à la
-- réapparition (durée, distance parcourue en silence, vitesse implicite).
CREATE TABLE IF NOT EXISTS gaps (
    mmsi                bigint           NOT NULL,
    start_ts            timestamptz      NOT NULL,   -- dernière position avant le silence
    source              text             NOT NULL,
    ship_name           text,
    flag                text,
    start_lat           double precision NOT NULL,
    start_lon           double precision NOT NULL,
    start_sog           double precision,
    start_port          text,
    start_dist_port_nm  double precision,
    end_ts              timestamptz,                 -- première position après le silence
    end_lat             double precision,
    end_lon             double precision,
    duration_s          double precision,
    distance_nm         double precision,
    implied_speed_kn    double precision,
    status              text             NOT NULL,   -- en_cours | terminee
    -- Qualification (voir darkfleet_spark/gap_sink.py) :
    --   panne_reception     : beaucoup de navires proches se taisent en même temps, ou notre flux était coupé
    --   couverture_inconnue : aucun autre navire entendu à proximité, ou zone d'ombre radio
    --   silence_a_l_arret   : navire immobile au large, voisins entendus (signal faible)
    --   suspecte            : navire en route, les voisins sont entendus, seul ce navire se tait
    verdict             text,
    simultaneous        integer,   -- coupures commençant à ±3 min dans un rayon de 40 NM (lui compris)
    active_nearby       integer,   -- navires entendus dans ce rayon dans les 10 min précédentes
    neighbors_heard     integer,   -- autres navires entendus à moins de 20 NM pendant le silence
    detected_ts         timestamptz      NOT NULL DEFAULT now(),
    closed_ts           timestamptz,
    PRIMARY KEY (mmsi, start_ts)
);
ALTER TABLE gaps ADD COLUMN IF NOT EXISTS listened_min   double precision;  -- minutes où le flux arrivait pendant le silence
ALTER TABLE gaps ADD COLUMN IF NOT EXISTS local_coverage double precision;  -- 0 à 1 : réception des navires en route à 5 NM
CREATE INDEX IF NOT EXISTS gaps_start ON gaps (start_ts DESC);
CREATE INDEX IF NOT EXISTS gaps_verdict ON gaps (verdict, start_ts DESC);

CREATE UNLOGGED TABLE IF NOT EXISTS gaps_staging (
    event_type          text             NOT NULL,   -- disparition | reapparition
    mmsi                bigint           NOT NULL,
    start_ts            timestamptz      NOT NULL,
    source              text             NOT NULL,
    ship_name           text,
    flag                text,
    start_lat           double precision NOT NULL,
    start_lon           double precision NOT NULL,
    start_sog           double precision,
    start_port          text,
    start_dist_port_nm  double precision,
    end_ts              timestamptz,
    end_lat             double precision,
    end_lon             double precision,
    duration_s          double precision,
    distance_nm         double precision,
    implied_speed_kn    double precision,
    batch_id            bigint           NOT NULL
);

GRANT SELECT ON gaps TO grafana;
