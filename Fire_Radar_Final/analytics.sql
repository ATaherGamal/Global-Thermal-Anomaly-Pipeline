-- =====================================================================
-- analytics.sql  -  NASA FIRMS Fire Radar: KPI queries + dashboard views
-- Database : fire_warehouse (PostgreSQL 16, populated by Spark streaming)
-- Source   : tables defined in db/init.sql (fire_detections, regional_metrics,
--            fire_alerts). Nothing in this file creates or alters those tables.
--
-- STRUCTURE
--   PART A  Schema + dashboard views (schema "analytics")
--             A1 fact/base      v_fire_detections
--             A2 KPI            v_kpi_summary
--             A3 trends         v_daily_trend, v_hourly_pattern, v_anomaly_daily
--             A4 geography      v_hotspot_grid, v_region_change
--             A5 alerts         v_alerts, v_alert_daily
--             A6 monitoring     v_data_quality, v_pipeline_health, v_ingest_hourly
--   PART B  Stand-alone KPI queries Q01..Q14 (run in any SQL client)
--
-- CONVENTIONS / ASSUMPTIONS (all documented, none invented data)
--   * event_timestamp is TIMESTAMPTZ and holds UTC acquisition time. "event_date"
--     and "event_hour_utc" are UTC; "*_cairo" columns convert with Africa/Cairo.
--   * "Latest data time" = MAX(event_timestamp). Rolling windows (24h / 7d / 30d)
--     are anchored on it, NOT on now(), so the dashboard stays meaningful when the
--     NASA feed is delayed. Staleness itself is reported in v_pipeline_health.
--   * FRP class bands (MW): <5 Low, 5-<10 Moderate, 10-<30 High, >=30 Extreme.
--     10 and 30 MW mirror the alert thresholds in spark_streaming/config.py
--     (ALERT_HIGH_FRP=10, CRITICAL = 3 x 10). 5 MW is an analyst choice.
--   * Hotspot level (per 0.1-degree grid cell, last 7 days) - ANALYST THRESHOLDS:
--       Critical : >=10 detections OR max FRP >=30 MW
--       High     : >=5  detections OR max FRP >=10 MW
--       Moderate : >=2  detections
--       Low      : 1 detection
--       Inactive : none in the last 7 days
--   * Anomaly rule (daily): z-score of daily detections vs the previous 7 days;
--     SPIKE if z >= 2, DROP if z <= -2, needs >= 5 baseline days (so >= 6 days of
--     data). The newest day is labelled PARTIAL_DAY and never judged.
--   * Monitoring thresholds are in v_pipeline_health comments.
--   * Geography: only latitude/longitude and region_grid exist in the data. A grid
--     cell's centre is parsed from region_grid ("27.2_31.0"; negative cells such as "-1.4_29.2" are valid); no external
--     geocoding / governorate lookup is used because none exists in the project.
-- =====================================================================


-- =====================================================================
-- PART A - VIEWS
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS analytics;

-- ---------------------------------------------------------------------
-- A1. v_fire_detections : cleaned fact table used by every other view.
--     One row per detection + derived, dashboard-ready columns.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_fire_detections AS
SELECT
    d.event_id,
    d.latitude,
    d.longitude,
    d.region_grid,
    split_part(d.region_grid, '_', 1)::double precision          AS grid_lat,
    split_part(d.region_grid, '_', 2)::double precision          AS grid_lon,
    d.event_timestamp,
    (d.event_timestamp AT TIME ZONE 'UTC')::timestamp            AS event_ts_utc,
    (d.event_timestamp AT TIME ZONE 'UTC')::date                 AS event_date,
    EXTRACT(HOUR FROM d.event_timestamp AT TIME ZONE 'UTC')::int AS event_hour_utc,
    (d.event_timestamp AT TIME ZONE 'Africa/Cairo')::timestamp   AS event_ts_cairo,
    EXTRACT(HOUR FROM d.event_timestamp AT TIME ZONE 'Africa/Cairo')::int AS event_hour_cairo,
    d.bright_ti4,
    d.bright_ti5,
    d.frp,
    CASE
        WHEN d.frp IS NULL THEN 'Unknown'
        WHEN d.frp <  5    THEN '1 Low (<5 MW)'
        WHEN d.frp < 10    THEN '2 Moderate (5-10 MW)'
        WHEN d.frp < 30    THEN '3 High (10-30 MW)'
        ELSE                    '4 Extreme (>=30 MW)'
    END                                                          AS frp_class,
    d.scan,
    d.track,
    ROUND((d.scan * d.track)::numeric, 3)                        AS pixel_area_km2,
    d.satellite,
    d.instrument,
    d.version,
    CASE lower(d.confidence) WHEN 'h' THEN 'High' WHEN 'n' THEN 'Nominal'
                             WHEN 'l' THEN 'Low'  ELSE 'Unknown' END AS confidence_label,
    CASE upper(d.daynight)   WHEN 'D' THEN 'Day' WHEN 'N' THEN 'Night'
                             ELSE 'Unknown' END                  AS day_night,
    d.ingested_at,
    ROUND((EXTRACT(EPOCH FROM (d.ingested_at - d.event_timestamp)) / 60)::numeric, 1)
                                                                 AS ingestion_lag_min
FROM public.fire_detections d;

-- ---------------------------------------------------------------------
-- A2. v_kpi_summary : ONE row, all headline KPI cards.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_kpi_summary AS
WITH a AS (SELECT MAX(event_timestamp) AS latest_ts FROM public.fire_detections)
SELECT
    a.latest_ts                                                              AS latest_detection_ts,
    COUNT(d.event_id)                                                        AS total_detections,
    COUNT(*) FILTER (WHERE d.event_timestamp >  a.latest_ts - INTERVAL '24 hours') AS detections_last_24h,
    COUNT(*) FILTER (WHERE d.event_timestamp >  a.latest_ts - INTERVAL '7 days')   AS detections_last_7d,
    COUNT(*) FILTER (WHERE d.event_timestamp >  a.latest_ts - INTERVAL '14 days'
                       AND d.event_timestamp <= a.latest_ts - INTERVAL '7 days')   AS detections_prev_7d,
    ROUND(AVG(d.frp)::numeric, 2)                                            AS avg_frp_mw,
    MAX(d.frp)                                                               AS max_frp_mw,
    ROUND(SUM(d.frp)::numeric, 1)                                            AS total_frp_mw,
    MAX(d.bright_ti4)                                                        AS max_bright_ti4_k,
    ROUND(AVG(d.bright_ti4)::numeric, 1)                                     AS avg_bright_ti4_k,
    ROUND(100.0 * COUNT(*) FILTER (WHERE lower(d.confidence) = 'h')
          / NULLIF(COUNT(*), 0), 1)                                          AS pct_high_confidence,
    ROUND(100.0 * COUNT(*) FILTER (WHERE upper(d.daynight) = 'N')
          / NULLIF(COUNT(*), 0), 1)                                          AS pct_night,
    COUNT(DISTINCT d.region_grid)                                            AS active_grid_cells,
    COUNT(DISTINCT d.region_grid) FILTER (WHERE d.event_timestamp > a.latest_ts - INTERVAL '7 days')
                                                                             AS active_grid_cells_7d,
    (SELECT COUNT(*) FROM public.fire_alerts)                                AS total_alerts,
    (SELECT COUNT(*) FROM public.fire_alerts WHERE severity = 'CRITICAL')    AS critical_alerts
FROM a LEFT JOIN public.fire_detections d ON TRUE
GROUP BY a.latest_ts;

-- ---------------------------------------------------------------------
-- A3a. v_daily_trend : gap-free daily series (date spine) with 7-day moving
--      average and day-over-day change. Days with no rows show 0 - check
--      v_ingest_hourly to tell "no fires" from "no ingestion".
--      is_latest_day = TRUE marks the newest day, which is usually INCOMPLETE
--      (data stops at the last satellite pass) - exclude it when judging drops.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_daily_trend AS
WITH bounds AS (
    SELECT MIN(event_date) AS d0, MAX(event_date) AS d1 FROM analytics.v_fire_detections
), spine AS (
    SELECT g::date AS event_date FROM bounds, generate_series(bounds.d0, bounds.d1, '1 day') g
), agg AS (
    SELECT event_date,
           COUNT(*)                                             AS detections,
           ROUND(AVG(frp)::numeric, 2)                          AS avg_frp,
           ROUND(SUM(frp)::numeric, 1)                          AS total_frp,
           MAX(frp)                                             AS max_frp,
           MAX(bright_ti4)                                      AS max_bright_ti4,
           COUNT(*) FILTER (WHERE confidence_label = 'High')    AS high_conf_detections,
           COUNT(DISTINCT region_grid)                          AS active_grids
    FROM analytics.v_fire_detections GROUP BY event_date
)
SELECT s.event_date,
       COALESCE(a.detections, 0)           AS detections,
       a.avg_frp, COALESCE(a.total_frp, 0) AS total_frp, a.max_frp, a.max_bright_ti4,
       COALESCE(a.high_conf_detections, 0) AS high_conf_detections,
       COALESCE(a.active_grids, 0)         AS active_grids,
       ROUND(AVG(COALESCE(a.detections, 0)) OVER (ORDER BY s.event_date
             ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2)         AS detections_ma7,
       COALESCE(a.detections, 0)
         - LAG(COALESCE(a.detections, 0)) OVER (ORDER BY s.event_date) AS detections_dod_change,
       (s.event_date = MAX(s.event_date) OVER ())                     AS is_latest_day  -- probably partial day
FROM spine s LEFT JOIN agg a USING (event_date);

-- ---------------------------------------------------------------------
-- A3b. v_hourly_pattern : detections by hour of day (UTC and Cairo) and
--      day/night - shows satellite overpass / diurnal fire behaviour.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_hourly_pattern AS
SELECT event_hour_utc, event_hour_cairo, day_night,
       COUNT(*)                         AS detections,
       ROUND(AVG(frp)::numeric, 2)      AS avg_frp,
       MAX(frp)                         AS max_frp
FROM analytics.v_fire_detections
GROUP BY event_hour_utc, event_hour_cairo, day_night;

-- ---------------------------------------------------------------------
-- A3c. v_anomaly_daily : flags unusual days (volume and total FRP) against
--      the previous 7 days. Baseline excludes the current day.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_anomaly_daily AS
WITH base AS (
    SELECT event_date, detections, total_frp, is_latest_day,
           AVG(detections)  OVER w AS base_mean,
           STDDEV_SAMP(detections) OVER w AS base_std,
           COUNT(*)         OVER w AS base_days,
           AVG(total_frp)   OVER w AS frp_mean,
           STDDEV_SAMP(total_frp) OVER w AS frp_std
    FROM analytics.v_daily_trend
    WINDOW w AS (ORDER BY event_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING)
)
SELECT event_date, detections, total_frp,
       ROUND(base_mean::numeric, 2) AS baseline_mean,
       ROUND(base_std::numeric, 2)  AS baseline_std,
       base_days,
       ROUND(((detections - base_mean) / NULLIF(base_std, 0))::numeric, 2) AS z_detections,
       ROUND(((total_frp  - frp_mean ) / NULLIF(frp_std , 0))::numeric, 2) AS z_total_frp,
       CASE WHEN is_latest_day THEN 'PARTIAL_DAY'          -- newest day is incomplete: not judged
            WHEN base_days < 5 THEN 'INSUFFICIENT_BASELINE'
            WHEN (detections - base_mean) / NULLIF(base_std, 0) >=  2 THEN 'SPIKE'
            WHEN (detections - base_mean) / NULLIF(base_std, 0) <= -2 THEN 'DROP'
            ELSE 'NORMAL' END                                          AS anomaly_flag
FROM base;

-- ---------------------------------------------------------------------
-- A4a. v_hotspot_grid : one row per 0.1-degree grid cell = thermal hotspot
--      map layer. Coordinates: centroid of the REAL detections in the cell
--      (centroid_lat/lon) and the nominal cell centre parsed from region_grid.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_hotspot_grid AS
WITH a AS (SELECT MAX(event_timestamp) AS latest_ts FROM public.fire_detections),
g AS (
    SELECT d.region_grid,
           MAX(d.grid_lat) AS grid_lat, MAX(d.grid_lon) AS grid_lon,
           AVG(d.latitude) AS centroid_lat, AVG(d.longitude) AS centroid_lon,
           COUNT(*)                                       AS detections_all,
           COUNT(*) FILTER (WHERE d.event_timestamp > a.latest_ts - INTERVAL '24 hours') AS detections_24h,
           COUNT(*) FILTER (WHERE d.event_timestamp > a.latest_ts - INTERVAL '7 days')   AS detections_7d,
           ROUND(SUM(d.frp)::numeric, 1)                  AS total_frp_mw,
           ROUND(AVG(d.frp)::numeric, 2)                  AS avg_frp_mw,
           MAX(d.frp)                                     AS max_frp_all,
           MAX(d.frp) FILTER (WHERE d.event_timestamp > a.latest_ts - INTERVAL '7 days') AS max_frp_7d,
           MAX(d.bright_ti4)                              AS max_bright_ti4_k,
           ROUND(AVG(d.bright_ti4)::numeric, 1)           AS avg_bright_ti4_k,
           ROUND(100.0 * COUNT(*) FILTER (WHERE d.confidence_label = 'High') / COUNT(*), 1) AS pct_high_conf,
           COUNT(DISTINCT d.event_date)                   AS days_active,
           MIN(d.event_timestamp)                         AS first_detection,
           MAX(d.event_timestamp)                         AS last_detection
    FROM analytics.v_fire_detections d CROSS JOIN a
    GROUP BY d.region_grid
)
SELECT g.*,
       CASE WHEN detections_7d >= 10 OR COALESCE(max_frp_7d, 0) >= 30 THEN 'Critical'
            WHEN detections_7d >=  5 OR COALESCE(max_frp_7d, 0) >= 10 THEN 'High'
            WHEN detections_7d >=  2                                  THEN 'Moderate'
            WHEN detections_7d =   1                                  THEN 'Low'
            ELSE 'Inactive' END                                           AS hotspot_level,
       CASE WHEN detections_7d >= 10 OR COALESCE(max_frp_7d, 0) >= 30 THEN 4
            WHEN detections_7d >=  5 OR COALESCE(max_frp_7d, 0) >= 10 THEN 3
            WHEN detections_7d >=  2 THEN 2 WHEN detections_7d = 1 THEN 1 ELSE 0 END AS hotspot_level_rank,
       RANK() OVER (ORDER BY detections_7d DESC, total_frp_mw DESC)       AS rank_7d,
       (SELECT COUNT(*) FROM public.fire_alerts fa WHERE fa.region_grid = g.region_grid) AS alerts_all_time
FROM g;

-- ---------------------------------------------------------------------
-- A4b. v_region_change : last 7 days vs previous 7 days per grid cell
--      (emerging / fading hotspots).
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_region_change AS
WITH a AS (SELECT MAX(event_timestamp) AS latest_ts FROM public.fire_detections),
c AS (
    SELECT d.region_grid,
           COUNT(*) FILTER (WHERE d.event_timestamp >  a.latest_ts - INTERVAL '7 days')  AS last_7d,
           COUNT(*) FILTER (WHERE d.event_timestamp >  a.latest_ts - INTERVAL '14 days'
                              AND d.event_timestamp <= a.latest_ts - INTERVAL '7 days')  AS prev_7d
    FROM public.fire_detections d CROSS JOIN a GROUP BY d.region_grid
)
SELECT region_grid, last_7d, prev_7d, last_7d - prev_7d AS change_abs,
       ROUND(100.0 * (last_7d - prev_7d) / NULLIF(prev_7d, 0), 1) AS change_pct,
       CASE WHEN prev_7d = 0 AND last_7d > 0 THEN 'NEW'
            WHEN last_7d > prev_7d THEN 'RISING'
            WHEN last_7d < prev_7d THEN 'FALLING' ELSE 'STABLE' END AS trend
FROM c WHERE last_7d > 0 OR prev_7d > 0;

-- ---------------------------------------------------------------------
-- A5a. v_alerts : fire_alerts + map coordinates. Cluster alerts carry NULL
--      lat/lon in the source, so the cell centre parsed from region_grid is
--      used for the map (map_source tells which).
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_alerts AS
SELECT a.alert_id, a.alert_type, a.severity,
       CASE a.severity WHEN 'CRITICAL' THEN 2 WHEN 'HIGH' THEN 1 ELSE 0 END AS severity_rank,
       a.event_id, a.region_grid,
       COALESCE(a.latitude,  split_part(a.region_grid, '_', 1)::double precision) AS map_lat,
       COALESCE(a.longitude, split_part(a.region_grid, '_', 2)::double precision) AS map_lon,
       CASE WHEN a.latitude IS NULL THEN 'grid centre' ELSE 'detection' END       AS map_source,
       a.event_timestamp, (a.event_timestamp AT TIME ZONE 'UTC')::date            AS alert_date,
       a.window_start, a.window_end, a.fire_count, a.frp, a.bright_ti4, a.confidence,
       a.alert_message, a.created_at
FROM public.fire_alerts a;

-- ---------------------------------------------------------------------
-- A5b. v_alert_daily : alerts per day / type / severity (trend of alerts).
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_alert_daily AS
SELECT alert_date, alert_type, severity, COUNT(*) AS alerts,
       COUNT(DISTINCT region_grid) AS grids_affected, MAX(frp) AS max_frp
FROM analytics.v_alerts
GROUP BY alert_date, alert_type, severity;

-- ---------------------------------------------------------------------
-- A6a. v_data_quality : one row per check. status = OK (0 failing rows) or
--      WARN. Checks use only columns that exist in the warehouse.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_data_quality AS
WITH t AS (SELECT COUNT(*) AS n FROM public.fire_detections),
checks AS (
  SELECT 1 AS ord, 'fire_detections' AS table_name, 'frp is NULL' AS check_name,
         COUNT(*) FILTER (WHERE frp IS NULL) AS failing_rows, (SELECT n FROM t) AS total_rows
         FROM public.fire_detections
  UNION ALL SELECT 2,'fire_detections','frp is negative',
         COUNT(*) FILTER (WHERE frp < 0), (SELECT n FROM t) FROM public.fire_detections
  UNION ALL SELECT 3,'fire_detections','bright_ti4 is NULL',
         COUNT(*) FILTER (WHERE bright_ti4 IS NULL), (SELECT n FROM t) FROM public.fire_detections
  UNION ALL SELECT 4,'fire_detections','confidence not in (l,n,h)',
         COUNT(*) FILTER (WHERE confidence IS NULL OR lower(confidence) NOT IN ('l','n','h')),
         (SELECT n FROM t) FROM public.fire_detections
  UNION ALL SELECT 5,'fire_detections','daynight not in (D,N)',
         COUNT(*) FILTER (WHERE daynight IS NULL OR upper(daynight) NOT IN ('D','N')),
         (SELECT n FROM t) FROM public.fire_detections
  UNION ALL SELECT 6,'fire_detections','outside Africa bbox (lat -35 to 38, lon -18 to 52)',
         COUNT(*) FILTER (WHERE latitude NOT BETWEEN -35.0 AND 38.0 OR longitude NOT BETWEEN -18.0 AND 52.0),
         (SELECT n FROM t) FROM public.fire_detections
  UNION ALL SELECT 7,'fire_detections','event_timestamp in the future (> now + 1h)',
         COUNT(*) FILTER (WHERE event_timestamp > now() + INTERVAL '1 hour'),
         (SELECT n FROM t) FROM public.fire_detections
  UNION ALL SELECT 8,'fire_detections','region_grid inconsistent with lat/lon',
         COUNT(*) FILTER (WHERE region_grid <> round(latitude::numeric,1)::text || '_' || round(longitude::numeric,1)::text),
         (SELECT n FROM t) FROM public.fire_detections
  UNION ALL SELECT 9,'fire_detections','same pixel/time/satellite under >1 event_id',
         COALESCE(SUM(c - 1), 0), (SELECT n FROM t)
         FROM (SELECT COUNT(*) c FROM public.fire_detections
               GROUP BY latitude, longitude, event_timestamp, satellite, instrument HAVING COUNT(*) > 1) x
  UNION ALL SELECT 10,'fire_alerts','event alert without matching detection',
         COUNT(*), (SELECT COUNT(*) FROM public.fire_alerts WHERE event_id IS NOT NULL)
         FROM public.fire_alerts fa
         WHERE fa.event_id IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM public.fire_detections d WHERE d.event_id = fa.event_id)
  UNION ALL SELECT 11,'regional_metrics','fire_count differs from detections in that window/grid',
         COUNT(*), (SELECT COUNT(*) FROM public.regional_metrics)
         FROM public.regional_metrics m
         WHERE m.fire_count <> (SELECT COUNT(*) FROM public.fire_detections d
                                WHERE d.region_grid = m.region_grid
                                  AND d.event_timestamp >= m.window_start
                                  AND d.event_timestamp <  m.window_end)
  UNION ALL SELECT 12,'fire_detections','detection with no regional_metrics window',
         COUNT(*), (SELECT n FROM t) FROM public.fire_detections d
         WHERE NOT EXISTS (SELECT 1 FROM public.regional_metrics m
                           WHERE m.region_grid = d.region_grid
                             AND d.event_timestamp >= m.window_start AND d.event_timestamp < m.window_end)
)
SELECT ord, table_name, check_name, failing_rows, total_rows,
       ROUND(100.0 * failing_rows / NULLIF(total_rows, 0), 2) AS failing_pct,
       CASE WHEN failing_rows = 0 THEN 'OK' ELSE 'WARN' END   AS status
FROM checks;

-- ---------------------------------------------------------------------
-- A6b. v_pipeline_health : one row per health indicator, from warehouse
--      timestamps only (the DB has no job-run table; Airflow / Kafka / Spark
--      run status is monitored by the streaming/ingestion owner - see docs).
--      Thresholds (ASSUMPTIONS, tune to the schedule - producer DAG is hourly):
--        minutes_since_last_ingest  WARN > 360 (6h), CRIT > 1440 (24h)
--        hours_since_latest_event   WARN > 24,       CRIT > 72
--        Table empty                CRIT
--      Latest-event age is generous because VIIRS passes and fires are sparse.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_pipeline_health AS
WITH s AS (
  SELECT (SELECT COUNT(*) FROM public.fire_detections)          AS n_det,
         (SELECT COUNT(*) FROM public.regional_metrics)         AS n_met,
         (SELECT COUNT(*) FROM public.fire_alerts)              AS n_alr,
         (SELECT MAX(event_timestamp) FROM public.fire_detections) AS last_event,
         (SELECT MAX(ingested_at)     FROM public.fire_detections) AS last_ingest,
         (SELECT MAX(updated_at)      FROM public.regional_metrics) AS last_metric,
         (SELECT MAX(created_at)      FROM public.fire_alerts)     AS last_alert,
         (SELECT COUNT(*) FROM public.fire_detections WHERE ingested_at > now() - INTERVAL '1 hour')  AS ing_1h,
         (SELECT COUNT(*) FROM public.fire_detections WHERE ingested_at > now() - INTERVAL '24 hours') AS ing_24h,
         (SELECT ROUND(AVG(EXTRACT(EPOCH FROM ingested_at - event_timestamp)/60)::numeric,1)
            FROM public.fire_detections WHERE ingested_at > now() - INTERVAL '24 hours') AS avg_lag_24h,
         (SELECT COUNT(*) FROM analytics.v_data_quality WHERE status <> 'OK') AS dq_warn
)
SELECT 1 AS ord, 'Data availability' AS category, 'fire_detections rows' AS indicator,
       n_det::text AS value, CASE WHEN n_det = 0 THEN 'CRITICAL' ELSE 'OK' END AS status, NULL::timestamptz AS ts FROM s
UNION ALL SELECT 2,'Data availability','regional_metrics rows', n_met::text, CASE WHEN n_met=0 THEN 'CRITICAL' ELSE 'OK' END, NULL FROM s
UNION ALL SELECT 3,'Data availability','fire_alerts rows',      n_alr::text, 'INFO', NULL FROM s
UNION ALL SELECT 4,'Freshness','latest detection (UTC)', to_char(last_event AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI'),
       CASE WHEN last_event IS NULL OR last_event < now() - INTERVAL '72 hours' THEN 'CRITICAL'
            WHEN last_event < now() - INTERVAL '24 hours' THEN 'WARNING' ELSE 'OK' END, last_event FROM s
UNION ALL SELECT 5,'Freshness','last successful load (ingested_at, UTC)', to_char(last_ingest AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI'),
       CASE WHEN last_ingest IS NULL OR last_ingest < now() - INTERVAL '24 hours' THEN 'CRITICAL'
            WHEN last_ingest < now() - INTERVAL '6 hours' THEN 'WARNING' ELSE 'OK' END, last_ingest FROM s
UNION ALL SELECT 6,'Freshness','last regional_metrics update (UTC)', to_char(last_metric AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI'),
       CASE WHEN last_metric IS NULL OR last_metric < now() - INTERVAL '24 hours' THEN 'CRITICAL'
            WHEN last_metric < now() - INTERVAL '6 hours' THEN 'WARNING' ELSE 'OK' END, last_metric FROM s
UNION ALL SELECT 7,'Freshness','last alert created (UTC)', COALESCE(to_char(last_alert AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI'),'none'),
       'INFO', last_alert FROM s
UNION ALL SELECT 8,'Throughput','rows ingested last 1 h',  ing_1h::text,  'INFO', NULL FROM s
UNION ALL SELECT 9,'Throughput','rows ingested last 24 h', ing_24h::text, 'INFO', NULL FROM s
-- NOTE: lag is only meaningful once the pipeline runs continuously; after a back-fill it reflects the load time of old satellite passes.
UNION ALL SELECT 10,'Throughput','avg ingestion lag, last 24 h (min)', COALESCE(avg_lag_24h::text,'n/a'), 'INFO', NULL FROM s
UNION ALL SELECT 11,'Data quality','failed quality checks (of 12)', dq_warn::text,
       CASE WHEN dq_warn = 0 THEN 'OK' ELSE 'WARNING' END, NULL FROM s;

-- ---------------------------------------------------------------------
-- A6c. v_ingest_hourly : rows loaded per hour (by ingested_at) - separates
--      "no fires" from "pipeline not loading". Gap-free over the loaded range.
-- ---------------------------------------------------------------------
CREATE OR REPLACE VIEW analytics.v_ingest_hourly AS
WITH b AS (SELECT date_trunc('hour', MIN(ingested_at)) h0, date_trunc('hour', MAX(ingested_at)) h1
           FROM public.fire_detections),
spine AS (SELECT generate_series(b.h0, b.h1, '1 hour') AS hour_ts FROM b),
agg AS (SELECT date_trunc('hour', ingested_at) AS hour_ts, COUNT(*) AS rows_loaded
        FROM public.fire_detections GROUP BY 1)
SELECT s.hour_ts, COALESCE(a.rows_loaded, 0) AS rows_loaded
FROM spine s LEFT JOIN agg a USING (hour_ts);


-- =====================================================================
-- PART B - STAND-ALONE KPI QUERIES  (read-only; run directly)
-- =====================================================================

-- Q01 Total detections + date coverage. Purpose: size and period of the dataset.
SELECT COUNT(*) AS total_detections, MIN(event_timestamp) AS first_ts, MAX(event_timestamp) AS last_ts,
       COUNT(DISTINCT (event_timestamp AT TIME ZONE 'UTC')::date) AS days_with_data
FROM public.fire_detections;

-- Q02 Detections in the last 24h / 7d relative to the latest data time.
SELECT COUNT(*) FILTER (WHERE event_timestamp > m.t - INTERVAL '24 hours') AS last_24h,
       COUNT(*) FILTER (WHERE event_timestamp > m.t - INTERVAL '7 days')   AS last_7d
FROM public.fire_detections, (SELECT MAX(event_timestamp) t FROM public.fire_detections) m;

-- Q03 Week-over-week change in detections. Purpose: headline trend direction.
WITH m AS (SELECT MAX(event_timestamp) t FROM public.fire_detections)
SELECT cur, prev, cur - prev AS change_abs, ROUND(100.0 * (cur - prev) / NULLIF(prev, 0), 1) AS change_pct
FROM (SELECT COUNT(*) FILTER (WHERE event_timestamp >  m.t - INTERVAL '7 days')  AS cur,
             COUNT(*) FILTER (WHERE event_timestamp >  m.t - INTERVAL '14 days'
                                AND event_timestamp <= m.t - INTERVAL '7 days')  AS prev
      FROM public.fire_detections, m) x;

-- Q04 Fire intensity: avg / max / total FRP (MW). Purpose: energy released, not just counts.
SELECT ROUND(AVG(frp)::numeric,2) AS avg_frp, MAX(frp) AS max_frp, ROUND(SUM(frp)::numeric,1) AS total_frp
FROM public.fire_detections WHERE frp IS NOT NULL;

-- Q05 Thermal extremes: max / avg brightness temperature channel I-4 (Kelvin).
SELECT MAX(bright_ti4) AS max_ti4_k, ROUND(AVG(bright_ti4)::numeric,1) AS avg_ti4_k,
       MAX(bright_ti5) AS max_ti5_k FROM public.fire_detections;

-- Q06 Confidence mix. Purpose: how reliable are detections (l/n/h).
SELECT confidence, COUNT(*) AS detections,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM public.fire_detections GROUP BY confidence ORDER BY detections DESC;

-- Q07 Daily detections with 7-day moving average (time series).
SELECT event_date, detections, detections_ma7, total_frp FROM analytics.v_daily_trend ORDER BY event_date;

-- Q08 Top 10 hotspot grid cells, last 7 days. Purpose: where to look first.
SELECT region_grid, centroid_lat, centroid_lon, detections_7d, total_frp_mw, max_frp_7d, hotspot_level
FROM analytics.v_hotspot_grid WHERE detections_7d > 0 ORDER BY detections_7d DESC, total_frp_mw DESC LIMIT 10;

-- Q09 Day vs night split. Purpose: nighttime detections are a standard persistent-heat indicator.
SELECT CASE upper(daynight) WHEN 'D' THEN 'Day' WHEN 'N' THEN 'Night' ELSE 'Unknown' END AS period,
       COUNT(*) AS detections, ROUND(AVG(frp)::numeric,2) AS avg_frp
FROM public.fire_detections GROUP BY 1 ORDER BY 2 DESC;

-- Q10 Alerts by type and severity.
SELECT alert_type, severity, COUNT(*) AS alerts, MAX(frp) AS max_frp, MAX(created_at) AS latest
FROM public.fire_alerts GROUP BY alert_type, severity ORDER BY alert_type, severity;

-- Q11 Anomalous days (z-score rule above).
SELECT event_date, detections, baseline_mean, z_detections, anomaly_flag
FROM analytics.v_anomaly_daily WHERE anomaly_flag IN ('SPIKE','DROP') ORDER BY event_date DESC;

-- Q12 Rising hotspots (last 7d vs previous 7d).
SELECT * FROM analytics.v_region_change WHERE trend IN ('RISING','NEW') ORDER BY change_abs DESC LIMIT 10;

-- Q13 Data-quality scorecard.
SELECT ord, table_name, check_name, failing_rows, total_rows, status FROM analytics.v_data_quality ORDER BY ord;

-- Q14 Pipeline freshness / availability (monitoring).
SELECT category, indicator, value, status FROM analytics.v_pipeline_health ORDER BY ord;
