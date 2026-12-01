-- NASA Satellite & Fire Radar Pipeline - Analytical Warehouse Schema
-- Database: fire_warehouse (PostgreSQL 16)

CREATE TABLE IF NOT EXISTS fire_detections (
    event_id        VARCHAR(32) PRIMARY KEY,
    latitude        DOUBLE PRECISION NOT NULL,
    longitude       DOUBLE PRECISION NOT NULL,
    bright_ti4      DOUBLE PRECISION,
    bright_ti5      DOUBLE PRECISION,
    scan            DOUBLE PRECISION,
    track           DOUBLE PRECISION,
    event_timestamp TIMESTAMPTZ NOT NULL,
    satellite       VARCHAR(16),
    instrument      VARCHAR(32),
    confidence      VARCHAR(8),
    version         VARCHAR(32),
    frp             DOUBLE PRECISION,
    daynight        VARCHAR(4),
    region_grid     VARCHAR(32) NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fire_detections_ts
    ON fire_detections (event_timestamp DESC);

CREATE INDEX IF NOT EXISTS idx_fire_detections_region
    ON fire_detections (region_grid);

CREATE INDEX IF NOT EXISTS idx_fire_detections_confidence
    ON fire_detections (confidence);


CREATE TABLE IF NOT EXISTS regional_metrics (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    region_grid     VARCHAR(32) NOT NULL,
    fire_count      BIGINT NOT NULL,
    avg_frp         DOUBLE PRECISION,
    max_bright_ti4  DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (window_start, window_end, region_grid)
);

CREATE INDEX IF NOT EXISTS idx_regional_metrics_region_window
    ON regional_metrics (region_grid, window_start DESC);


CREATE TABLE IF NOT EXISTS fire_alerts (
    alert_id        VARCHAR(64) PRIMARY KEY,
    alert_type      VARCHAR(32) NOT NULL,
    severity        VARCHAR(16) NOT NULL,
    event_id        VARCHAR(32),
    region_grid     VARCHAR(32) NOT NULL,
    latitude        DOUBLE PRECISION,
    longitude       DOUBLE PRECISION,
    event_timestamp TIMESTAMPTZ,
    window_start    TIMESTAMPTZ,
    window_end      TIMESTAMPTZ,
    fire_count      BIGINT,
    frp             DOUBLE PRECISION,
    bright_ti4      DOUBLE PRECISION,
    confidence      VARCHAR(8),
    alert_message   TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_fire_alerts_type_ts
    ON fire_alerts (alert_type, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_fire_alerts_region
    ON fire_alerts (region_grid);
