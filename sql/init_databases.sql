-- Initialisation des bases et tables partagees (Contrat Interface 3)
CREATE DATABASE mlflow;
CREATE DATABASE airflow;

\connect bi_gold;

-- 1. Table temps reel pour Grafana (miroir de s3a://lakehouse/gold/engine_predictions)
CREATE TABLE IF NOT EXISTS gold_engine_predictions (
    unit_id               INT NOT NULL,
    time_cycles           INT NOT NULL,
    event_timestamp       TIMESTAMP NOT NULL,
    predicted_rul         DOUBLE PRECISION NOT NULL,
    failure_imminent      SMALLINT NOT NULL CHECK (failure_imminent IN (0, 1)),
    criticality_level     VARCHAR(16) NOT NULL
                          CHECK (criticality_level IN ('NORMAL', 'VIGILANCE', 'CRITIQUE')),
    window_size_used      INT NOT NULL DEFAULT 5,
    model_version         VARCHAR(64) NOT NULL,
    prediction_timestamp  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (unit_id, time_cycles, window_size_used)
);

-- Regle metier figee pour criticality_level :
--   CRITIQUE  : predicted_rul <= 15  (failure_imminent = 1)
--   VIGILANCE : 15 < predicted_rul <= 40
--   NORMAL    : predicted_rul > 40

-- 2. Cube analytique Spark SQL pour Superset (miroir de gold/cube_fleet_health)
CREATE TABLE IF NOT EXISTS gold_cube_fleet_health (
    criticality_level      VARCHAR(16), -- NULL autorise (sous-totaux CUBE Spark SQL)
    cycle_bucket           VARCHAR(16), -- '0-50', '51-100', '100+' ou NULL
    window_size_used       INT NOT NULL,
    engine_count           INT NOT NULL,
    avg_predicted_rul      DOUBLE PRECISION,
    min_predicted_rul      DOUBLE PRECISION,
    imminent_failure_count INT NOT NULL,
    fleet_availability_pct DOUBLE PRECISION,
    computed_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. Suivi Qualite (alimentee par Ali via GE, lue par Grafana & Catalogue de Wissal)
CREATE TABLE IF NOT EXISTS quality_check_metrics (
    check_id              SERIAL PRIMARY KEY,
    layer                 VARCHAR(16) NOT NULL, -- 'SILVER'
    total_rows            INT NOT NULL,
    valid_rows            INT NOT NULL,
    quarantined_rows      INT NOT NULL,
    success_rate_pct      DOUBLE PRECISION NOT NULL,
    checked_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 4. Logs Maintenance pseudonymises (demonstration RGPD / SHA-256 geree par Wissal)
CREATE TABLE IF NOT EXISTS maintenance_logs_pseudonymized (
    log_id                 SERIAL PRIMARY KEY,
    unit_id                INT NOT NULL,
    technician_hash_sha256 VARCHAR(64) NOT NULL,
    action_type            VARCHAR(32) NOT NULL,
    logged_at              TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
