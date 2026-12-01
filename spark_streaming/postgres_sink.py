"""Idempotent PostgreSQL sinks executed via Spark foreachBatch."""
import logging
from typing import Callable, Iterable, Sequence

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame

from config import StreamingConfig
from transformations import extract_cluster_alerts, extract_event_alerts

log = logging.getLogger(__name__)

UPSERT_DETECTIONS_SQL = """
    INSERT INTO fire_detections (
        event_id, latitude, longitude, bright_ti4, bright_ti5,
        scan, track, event_timestamp, satellite, instrument,
        confidence, version, frp, daynight, region_grid
    ) VALUES %s
    ON CONFLICT (event_id) DO UPDATE SET
        latitude = EXCLUDED.latitude,
        longitude = EXCLUDED.longitude,
        bright_ti4 = EXCLUDED.bright_ti4,
        bright_ti5 = EXCLUDED.bright_ti5,
        scan = EXCLUDED.scan,
        track = EXCLUDED.track,
        event_timestamp = EXCLUDED.event_timestamp,
        satellite = EXCLUDED.satellite,
        instrument = EXCLUDED.instrument,
        confidence = EXCLUDED.confidence,
        version = EXCLUDED.version,
        frp = EXCLUDED.frp,
        daynight = EXCLUDED.daynight,
        region_grid = EXCLUDED.region_grid,
        ingested_at = CURRENT_TIMESTAMP;
"""

UPSERT_METRICS_SQL = """
    INSERT INTO regional_metrics (
        window_start, window_end, region_grid, fire_count, avg_frp, max_bright_ti4
    ) VALUES %s
    ON CONFLICT (window_start, window_end, region_grid) DO UPDATE SET
        fire_count = EXCLUDED.fire_count,
        avg_frp = EXCLUDED.avg_frp,
        max_bright_ti4 = EXCLUDED.max_bright_ti4,
        updated_at = CURRENT_TIMESTAMP;
"""

UPSERT_ALERTS_SQL = """
    INSERT INTO fire_alerts (
        alert_id, alert_type, severity, event_id, region_grid,
        latitude, longitude, event_timestamp, window_start, window_end,
        fire_count, frp, bright_ti4, confidence, alert_message
    ) VALUES %s
    ON CONFLICT (alert_id) DO UPDATE SET
        severity = EXCLUDED.severity,
        fire_count = EXCLUDED.fire_count,
        frp = EXCLUDED.frp,
        bright_ti4 = EXCLUDED.bright_ti4,
        alert_message = EXCLUDED.alert_message,
        created_at = CURRENT_TIMESTAMP;
"""


def _execute_upsert(dsn: str, sql: str, rows: Sequence[tuple]) -> int:
    if not rows:
        return 0
    with psycopg2.connect(dsn) as conn:
        with conn.cursor() as cur:
            execute_values(cur, sql, rows, page_size=500)
        conn.commit()
    return len(rows)


def _collect_rows(df: DataFrame, columns: Iterable[str]) -> list[tuple]:
    cols = list(columns)
    return [tuple(row[c] for c in cols) for row in df.select(*cols).collect()]


def make_detections_batch_writer(cfg: StreamingConfig) -> Callable[[DataFrame, int], None]:
    """Return a foreachBatch handler that writes fire_detections and event-level fire_alerts."""
    detection_cols = (
        "event_id", "latitude", "longitude", "bright_ti4", "bright_ti5",
        "scan", "track", "event_timestamp", "satellite", "instrument",
        "confidence", "version", "frp", "daynight", "region_grid",
    )
    alert_cols = (
        "alert_id", "alert_type", "severity", "event_id", "region_grid",
        "latitude", "longitude", "event_timestamp", "window_start", "window_end",
        "fire_count", "frp", "bright_ti4", "confidence", "alert_message",
    )

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df.persist()
        try:
            det_rows = _collect_rows(batch_df, detection_cols)
            n_det = _execute_upsert(cfg.pg_dsn, UPSERT_DETECTIONS_SQL, det_rows)

            alerts_df = extract_event_alerts(batch_df, cfg)
            alert_rows = _collect_rows(alerts_df, alert_cols)
            n_alerts = _execute_upsert(cfg.pg_dsn, UPSERT_ALERTS_SQL, alert_rows)

            log.info(
                "Batch %d [detections]: upserted %d fire_detections, %d event fire_alerts",
                batch_id, n_det, n_alerts,
            )
        finally:
            batch_df.unpersist()

    return write_batch


def make_metrics_batch_writer(cfg: StreamingConfig) -> Callable[[DataFrame, int], None]:
    """Return a foreachBatch handler that writes regional_metrics and cluster-spike fire_alerts."""
    metric_cols = (
        "window_start", "window_end", "region_grid",
        "fire_count", "avg_frp", "max_bright_ti4",
    )
    alert_cols = (
        "alert_id", "alert_type", "severity", "event_id", "region_grid",
        "latitude", "longitude", "event_timestamp", "window_start", "window_end",
        "fire_count", "frp", "bright_ti4", "confidence", "alert_message",
    )

    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        batch_df.persist()
        try:
            metric_rows = _collect_rows(batch_df, metric_cols)
            n_metrics = _execute_upsert(cfg.pg_dsn, UPSERT_METRICS_SQL, metric_rows)

            cluster_alerts_df = extract_cluster_alerts(batch_df, cfg)
            alert_rows = _collect_rows(cluster_alerts_df, alert_cols)
            n_alerts = _execute_upsert(cfg.pg_dsn, UPSERT_ALERTS_SQL, alert_rows)

            log.info(
                "Batch %d [metrics]: upserted %d regional_metrics, %d cluster fire_alerts",
                batch_id, n_metrics, n_alerts,
            )
        finally:
            batch_df.unpersist()

    return write_batch
