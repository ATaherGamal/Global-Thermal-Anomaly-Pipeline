// Power BI Desktop > Get Data > Blank Query > Advanced Editor. One query per view.
// Connection values come from spark_streaming/README.md (host: localhost:5433, db fire_warehouse, user fire_user).
// Use IMPORT mode for all queries (see Dashboard_Documentation.pdf, section Refresh).
// Create two parameters first:  pServer = "localhost:5433"   pDatabase = "fire_warehouse"
// Run analytics.sql against fire_warehouse BEFORE connecting.
// Repeat the block below for each view name:
//   v_fire_detections, v_kpi_summary, v_daily_trend, v_hourly_pattern, v_anomaly_daily,
//   v_hotspot_grid, v_region_change, v_alerts, v_alert_daily,
//   v_data_quality, v_pipeline_health, v_ingest_hourly
let
    Source = PostgreSQL.Database(pServer, pDatabase),
    View   = Source{[Schema="analytics", Item="v_fire_detections"]}[Data]
in
    View

// Optional - Query-level type fix for the fact table (timestamps arrive as datetimezone):
// let
//     Source = PostgreSQL.Database(pServer, pDatabase),
//     V      = Source{[Schema="analytics", Item="v_fire_detections"]}[Data],
//     Typed  = Table.TransformColumnTypes(V, {{"event_date", type date}, {"latitude", type number}, {"longitude", type number}})
// in  Typed
