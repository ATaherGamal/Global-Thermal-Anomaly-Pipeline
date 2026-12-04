# PowerBI_Dashboard - page-by-page build specification
Theme: 04_Theme_FireRadar.json. Canvas 16:9 (1280x720). Fields from the analytics views; measures from 03_Measures.dax.
Global slicers (sync across pages 1-4): Date range (DimDate[Date], Between), Confidence (v_fire_detections[confidence_label]), Day/Night (day_night), FRP class (frp_class).

## Page 1 - Overview
| Visual | Fields |
|---|---|
| KPI cards (6) | [Detections], [Detections Last 7D] (+ [WoW Change %] as subtitle), [Total FRP (MW)], [Max FRP (MW)], [Max Brightness TI4 (K)], [Pct High Confidence] |
| Line + column | X v_daily_trend[event_date]; columns detections; line detections_ma7 |
| Donut | Legend confidence_label, Values [Detections] |
| Clustered column | X day_night, Y [Detections]; second series [Avg FRP (MW)] |
| Table (top grids) | v_hotspot_grid: region_grid, detections_7d, total_frp_mw, max_frp_7d, hotspot_level (cond. format with [Hotspot Colour]); Top N 10 by detections_7d |

## Page 2 - Thermal Hotspots Map
| Visual | Fields |
|---|---|
| Map / Azure Map (bubble) - hotspot layer | Lat v_hotspot_grid[centroid_lat], Lon [centroid_lon], Size detections_7d, Legend hotspot_level, Tooltip: region_grid, detections_7d, detections_24h, max_frp_7d, max_bright_ti4_k, pct_high_conf, last_detection |
| Map - detection points | Lat/Lon v_fire_detections[latitude]/[longitude], Size frp, Legend frp_class, Tooltip: event_ts_utc, frp, bright_ti4, confidence_label, day_night, region_grid (responds to Date slicer) |
| Slicer | v_hotspot_grid[hotspot_level] |
| Table | v_hotspot_grid detail |
Coordinates are real detection coordinates (centroid of real points per cell). No geocoding is applied. Basemap needs internet access.

## Page 3 - Trends & Anomalies
| Visual | Fields |
|---|---|
| Line | v_daily_trend: detections, detections_ma7 |
| Line | v_daily_trend: total_frp, avg_frp |
| Scatter/column + markers | v_anomaly_daily: event_date, z_detections; filter anomaly_flag in (SPIKE, DROP) -> table below |
| Clustered column | v_hourly_pattern: event_hour_cairo (or utc), detections, split by day_night |
| Table | v_region_change: region_grid, last_7d, prev_7d, change_abs, change_pct, trend (RISING/NEW/FALLING) |

## Page 4 - Alerts
| Visual | Fields |
|---|---|
| Cards | [Alerts], [Critical Alerts] |
| Stacked column | v_alert_daily: alert_date x alerts, legend severity |
| Map | v_alerts[map_lat], [map_lon], legend severity, tooltip alert_message, frp, created_at |
| Table | v_alerts: created_at, severity, alert_type, region_grid, frp, alert_message (sort created_at desc) |
Alert rules (from spark_streaming/config.py): HIGH_FRP_HIGH_CONFIDENCE = confidence h and FRP > 10 MW (CRITICAL >= 30); CLUSTER_SPIKE = 1h grid window with >= 5 detections or avg FRP >= 15 MW (CRITICAL >= 10 detections).

## Page 5 - Monitoring (see Monitoring section of Dashboard_Documentation.pdf)
| Visual | Fields |
|---|---|
| Cards | [Pipeline Status], [DQ Checks Failed], [Data Age (hours)], [Last Refresh (Power BI)] |
| Table (cond. format on status) | v_pipeline_health: category, indicator, value, status |
| Table | v_data_quality: check_name, failing_rows, total_rows, failing_pct, status |
| Column | v_ingest_hourly: hour_ts x rows_loaded |
Scope: warehouse-side signals only. Airflow DAG / Kafka / Spark job status belong to the ingestion/streaming owner (Airflow UI :8080, Kafka UI :8081) and are intentionally not duplicated.

## Page 6 - Data Detail (drill-through)
Table of v_fire_detections (event_ts_utc, region_grid, latitude, longitude, frp, bright_ti4, confidence_label, day_night, satellite). Drill-through target from hotspot grid (field region_grid).

## Refresh
Import mode; Home > Refresh in Desktop. For scheduled refresh publish to Power BI Service and install an On-premises data gateway (the warehouse is on localhost:5433 via Docker); schedule >= hourly to match the hourly producer DAG.
