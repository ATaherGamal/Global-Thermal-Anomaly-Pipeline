# Data model

Star-ish model; every view is self-contained so relationships are few.

| From (many) | To (one) | Column | Direction |
|---|---|---|---|
| v_fire_detections[event_date] | DimDate[Date] | date | single |
| v_fire_detections[region_grid] | v_hotspot_grid[region_grid] | grid | single (grid -> detections) |
| v_alerts[region_grid] | v_hotspot_grid[region_grid] | grid | single |
| v_alerts[alert_date] | DimDate[Date] | date | single |
| v_daily_trend / v_anomaly_daily [event_date] | DimDate[Date] | date | single |

DimDate = `CALENDAR(MIN(v_fire_detections[event_date]), MAX(v_fire_detections[event_date]))` (calculated table).
v_kpi_summary, v_pipeline_health, v_data_quality, v_ingest_hourly, v_hourly_pattern, v_region_change are stand-alone (no relationships).
Mark DimDate[Date] as date table. Set latitude/longitude columns Data Category = Latitude / Longitude.
