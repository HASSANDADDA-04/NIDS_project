-- Schéma PostgreSQL du projet NIDS (alertes + exécutions de modèle).
-- Volontairement minimal : les volumes de flux restent en Parquet.

CREATE TABLE IF NOT EXISTS security_alerts (
    alert_id        TEXT PRIMARY KEY,           -- empreinte : évite les doublons au rejeu
    detected_at     TIMESTAMP   NOT NULL DEFAULT now(),
    label_predicted TEXT        NOT NULL,       -- ATTACK / BENIGN
    score           DOUBLE PRECISION,           -- probabilité réelle du modèle (jamais inventée)
    severity        TEXT        NOT NULL,       -- low / medium / high
    model_version   TEXT        NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'nouveau',
    source_ip       TEXT,
    destination_ip  TEXT,
    flow_signature  TEXT
);

CREATE INDEX IF NOT EXISTS idx_alerts_detected_at ON security_alerts (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_severity    ON security_alerts (severity);
CREATE INDEX IF NOT EXISTS idx_alerts_status      ON security_alerts (status);

CREATE TABLE IF NOT EXISTS model_runs (
    run_id        SERIAL PRIMARY KEY,
    run_at        TIMESTAMP   NOT NULL DEFAULT now(),
    model_name    TEXT        NOT NULL,
    model_version TEXT        NOT NULL,
    f1            DOUBLE PRECISION,
    recall        DOUBLE PRECISION,
    precision     DOUBLE PRECISION,
    notes         TEXT
);
