-- Jours 6-7 : rencontres en mer (détecteur [3]).
-- Idempotent : peut être rejoué sur une base existante.

-- Un épisode de rencontre entre deux navires (mmsi_a < mmsi_b). Prolongé tant que les
-- observations de proximité se suivent à moins de 10 min d'intervalle, puis clos.
CREATE TABLE IF NOT EXISTS encounters (
    id              bigserial        PRIMARY KEY,
    mmsi_a          bigint           NOT NULL,
    mmsi_b          bigint           NOT NULL,
    source          text             NOT NULL,
    start_ts        timestamptz      NOT NULL,
    end_ts          timestamptz      NOT NULL,
    min_dist_nm     double precision NOT NULL,
    lat             double precision NOT NULL,
    lon             double precision NOT NULL,
    name_a          text,
    name_b          text,
    flag_a          text,
    flag_b          text,
    category_a      text,              -- registre des navires (jour 3), au moment de la qualification
    category_b      text,
    max_sog         double precision,
    dist_port_nm    double precision,
    dark_involved   boolean          NOT NULL DEFAULT false,  -- coupure de balise de l'un des deux autour de la rencontre
    status          text             NOT NULL,                -- en_cours | terminee
    -- transbordement_suspect | peche_en_paire | rencontre_breve (voir encounter_sink.py)
    verdict         text             NOT NULL,
    detected_ts     timestamptz      NOT NULL DEFAULT now(),
    updated_ts      timestamptz      NOT NULL DEFAULT now(),
    CHECK (mmsi_a < mmsi_b)
);
CREATE INDEX IF NOT EXISTS encounters_pair ON encounters (mmsi_a, mmsi_b, source, end_ts DESC);
CREATE INDEX IF NOT EXISTS encounters_start ON encounters (start_ts DESC);

CREATE UNLOGGED TABLE IF NOT EXISTS encounters_staging (
    mmsi_a          bigint           NOT NULL,
    mmsi_b          bigint           NOT NULL,
    source          text             NOT NULL,
    first_ts        timestamptz      NOT NULL,
    last_ts         timestamptz      NOT NULL,
    min_dist_nm     double precision NOT NULL,
    lat             double precision NOT NULL,
    lon             double precision NOT NULL,
    name_a          text,
    name_b          text,
    flag_a          text,
    flag_b          text,
    max_sog         double precision,
    dist_port_nm    double precision,
    batch_id        bigint           NOT NULL
);

GRANT SELECT ON encounters TO grafana;
