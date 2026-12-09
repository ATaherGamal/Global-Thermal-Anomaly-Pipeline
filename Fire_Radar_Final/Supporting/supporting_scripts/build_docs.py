"""Builds Dashboard_Documentation.pdf, User_Manual.pdf, Testing_Report.pdf (Africa, 5-9 Dec 2026).
Usage: python3 build_docs.py <package root>"""
import sys, json, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pdfkit import *
from reportlab.platypus import Image
ROOT = sys.argv[1]; FIG = ROOT + '/Supporting/figs/'
TA = json.load(open(ROOT + '/Supporting/test_results_africa.json')); TH = json.load(open(ROOT + '/Supporting/t_af.json'))
LIMITS = [
 "<b>Window:</b> 5-9 Dec 2026 only (5 days, 142,080 detections; 9 Dec is partial, data ends 14:05 UTC). Week-over-week change cannot be computed, every cell in v_region_change is NEW, and the daily anomaly rule (needs 7 days) shows only INSUFFICIENT_BASELINE / PARTIAL_DAY.",
 "<b>Satellite:</b> VIIRS_SNPP_NRT returned no rows for Africa on 9 Dec; all data is VIIRS_NOAA20_NRT (satellite code N20).",
 "<b>The warehouse was built by a Python port of the Spark job</b> (Supporting/supporting_scripts/build_africa_warehouse.py), not by a live Kafka/Spark run: the NASA host could not be reached from the build environment, so the raw FIRMS CSV (142,080 rows) was downloaded in a browser on the team laptop and processed with the same rules as spark_streaming (event_id, bounds, grid rounding, 1-hour windows, alert thresholds). The result is verified against an independent pandas calculation (Suite A), but it has not been compared with a real Spark run.",
 "<b>Pipeline-health figures are artefacts of a one-off bulk load</b>: ingested_at is the load time, so 'rows loaded per hour' shows a single bar and ingestion lag is about 5 days. v_ingest_hourly and the throughput indicators are not meaningful until the live pipeline runs.",
 "<b>Grid labels:</b> region_grid uses half-up rounding and writes a rounded zero as 0.0 (assumption: Spark's decimal rounding has no negative zero). If the real Spark job writes -0.0 for a few cells near 0, those cells would be labelled differently.",
 "<b>Power BI:</b> the file reads the workbook at C:\\Users\\VICTUS\\Downloads\\Fire_Radar_Desktop\\Nasa Dashboard Africa.xlsx. On another computer, change the source (Home &gt; Transform data &gt; Source of each query, or copy the workbook to that path). The Hotspots map (Azure Maps) opens at world zoom; zoom in to Africa. About 21,000 cells overlap heavily at that scale. It was not tested in the Power BI Service.",
 "<b>HTML dashboard:</b> the map groups detections into 0.25° cells (7,846 bubbles) to keep the offline file under 1 MB; the totals still equal the full data (tests H05-H06). Alerts show the 12 most recent of 14,104.",
 "<b>VIIRS detections are thermal anomalies</b>, not confirmed fires: gas flares, industrial heat and agricultural burning also appear. The strongest cell (-1.4_29.2, 427 detections on all 5 days, 7,316 MW) is detected repeatedly, which suggests a fixed heat source; the data cannot name it, so it should be checked before being read as a fire.",
 "<b>The Africa query box</b> (-35..38 N, -18..52 E) is a rectangle, not a border: it includes parts of the Arabian Peninsula, Middle East and southern Europe ",
 "<b>Security:</b> the FIRMS map key was pasted in chat to fetch the data; change it after delivery. Never distribute a .env file; none is in this package."]
# ---- Documentation ----
s = [P("1. Purpose and status", H1),
 P("Analytics layer over the NASA FIRMS Fire Radar pipeline (Airflow &rarr; Kafka &rarr; Spark &rarr; PostgreSQL), configured for <b>Africa</b> (bounding box -35..38 N, -18..52 E). It adds a read-only schema <i>analytics</i> with 12 views, 14 KPI queries, a 6-page Power BI report and an offline HTML dashboard."),
 table([["Item", "Status"],
  ["analytics.sql", "12 views + 14 KPI queries; executed on PostgreSQL 16 on the Africa warehouse (142,080 detections); data-quality check 'outside Africa bbox' adapted; 0 failing rows on all 12 checks."],
  ["PowerBI_Dashboard.pbix", "6 pages. Source repointed to the Africa workbook, refreshed and saved in Power BI Desktop; Overview, Hotspots, Detections and Alerts, Trends, Monitoring and Data Detail were checked against the views (Testing Report, section 3)."],
  ["Dashboard/NASA_FireRadar_Dashboard.html", "Offline dashboard of the same data, 19 of 19 tests pass."],
  ["Source_Data/", "The 12 view exports (CSV, UTC) and Nasa Dashboard Africa.xlsx (12 sheets named after the views)."],
  ["Testing", "Suite A (20 SQL/data tests) and Suite H (19 HTML tests) passed; Power BI checks are manual (section 3 of the Testing Report)."]], [5, 12]),
 P("2. Data and method", H1),
 *bullets(["<b>Source:</b> NASA FIRMS area API, VIIRS_NOAA20_NRT, box -18,-35,52,38, last 5 days: 142,080 rows, 5-9 Dec 2026, all satellite N20.",
  "<b>Warehouse tables</b> (db/init.sql): fire_detections (142,080), regional_metrics (43,896 one-hour cell windows), fire_alerts (14,104: 4,250 high-FRP event alerts + 9,854 cluster alerts). Same schema as the pipeline.",
  "<b>Rules</b> (spark_streaming/config.py): event alert = confidence high and FRP &gt; 10 MW (CRITICAL from 30 MW); cluster alert = at least 5 detections or average FRP at least 15 MW in a 1-hour 0.1° cell (CRITICAL from 10 detections). 0.1° grid labels such as -1.4_29.2.",
  "<b>Timestamps</b> are UTC. Columns named *_cairo are kept for compatibility with the original workbook and equal UTC+2; the dashboards use UTC."]),
 P("3. Findings (5-9 Dec 2026)", H1),
 table([["KPI", "Value"], ["Detections", "142,080 (43,739 in the 24 h before the latest detection, 9 Dec 14:05 UTC)"], ["Active 0.1° cells", "21,308: 4,540 Critical, 5,434 High, 5,504 Moderate, 5,830 Low (documented rule)"],
  ["Fire power (FRP)", "average 8.28 MW, maximum 817.79 MW, total 1,176,281 MW. Classes: 72,437 low (&lt;5), 40,358 moderate (5-10), 23,818 high (10-30), 5,467 extreme (&ge;30)"],
  ["Confidence", "4.3% high (6,152), 86.1% nominal, 9.5% low"], ["Day / night", "18.3% night (25,953), 81.7% day (116,127)"], ["Alerts", "14,104: 3,478 CRITICAL (843 event, 2,635 cluster), 10,626 HIGH"],
  ["Data quality", "12 checks, 0 failing rows"]], [4.5, 12.5]),
 Image(FIG + 'map.png', width=11.5 * cm, height=10.9 * cm),
 P("<b>Where.</b> Detections concentrate in the savanna belts either side of the equator (Sahel to Central Africa in the northern hemisphere in December, southern Africa and Madagascar). The strongest cell by total fire power is <b>-1.4_29.2</b> (427 detections on all 5 days, 7,316 MW, maximum 287 MW), followed by 8.8_31.7 (92 detections, 5,359 MW, maximum 457.87 MW) and 6.7_26.6 (108 detections, 3,272 MW). The single strongest detection is 817.79 MW (5 Dec). Persistent, repeated detections in one cell are typical of a fixed heat source; the data cannot name the source."),
 KeepTogether([Image(FIG + 'daily.png', width=11.5 * cm, height=5.2 * cm), Image(FIG + 'hourly.png', width=11.5 * cm, height=5.2 * cm)]),
 P("<b>Timing.</b> Daily detections: 24,352 (5 Dec), 19,855, 27,336, 38,952 (8 Dec) and 31,585 on the partial 9 Dec. Detections occur at the NOAA-20 overpass hours (UTC 21-03 and 09-15), so the hour chart shows the satellite schedule as much as fire behaviour; most detections fall at 10-12 UTC (early afternoon over Africa)."),
 P("4. Architecture", H1),
 Preformatted("""NASA FIRMS API -> producer -> Kafka 'nasa-fires' -> Spark Streaming -> PostgreSQL (fire_warehouse)
                                                                     | read only
                                                                     v
                                    schema analytics: 12 views -> Power BI (Import, 6 pages)
                                                                -> HTML dashboard (offline)""", CODE),
 P("5. Views (schema analytics)", H1),
 table([["View", "Grain"], ["v_fire_detections", "1 row per detection + derived columns (UTC date/hour, labels, FRP class, grid centre, ingestion lag)"], ["v_kpi_summary", "1 row, headline KPIs"], ["v_daily_trend", "1 row per day (gap-free), 7-day average"], ["v_hourly_pattern", "hour x day/night"], ["v_anomaly_daily", "1 row per day, z-scores and flag"], ["v_hotspot_grid", "1 row per 0.1° cell: counts, FRP, centroid, hotspot level, rank"], ["v_region_change", "cells active in the last 14 days, last 7 vs previous 7 days"], ["v_alerts / v_alert_daily", "alert; alert-day-type-severity"], ["v_data_quality", "12 checks"], ["v_pipeline_health", "11 indicators"], ["v_ingest_hourly", "rows per ingestion hour"]], [4, 13]),
 P("Thresholds marked as analyst assumptions: hotspot level (Critical: &ge;10 detections or &ge;30 MW; High: &ge;5 or &ge;10 MW; Moderate: &ge;2; Low: 1), FRP class edge at 5 MW, anomaly |z| &ge; 2 (needs 7 days), staleness limits (load age warn 6 h / critical 24 h). Tune them once weeks of data exist."),
 P("6. Refreshing", H1),
 *bullets(["Run the pipeline (docker compose up -d; unpause and trigger the Airflow DAG; run Spark once), apply analytics.sql, export the 12 views as CSV, rebuild the workbook with Supporting/supporting_scripts/make_xlsx.py, and replace the workbook the Power BI report reads, then Home &gt; Refresh.",
  "HTML: python Supporting/refresh_scripts/build_html.py &lt;csv folder&gt; out.html builds the full-point template; the shipped slimmed file comes from slim_dashboard.py (0.25° cells). Nothing updates Power BI by itself."]),
 P("7. Limitations", H1), *bullets(LIMITS)]
build(ROOT + '/Dashboard_Documentation.pdf', "Dashboard Documentation", "Fire Radar - Africa, analytics, SQL, KPIs, dashboards and architecture", s)
# ---- Manual ----
m = [P("1. What this is", H1), P("Fire Radar shows where and how strongly satellites detected heat over Africa between 5 and 9 Dec 2026. A <b>thermal detection</b> is an unusually hot satellite pixel: worth checking, not a confirmed fire."),
 P("2. Power BI report (PowerBI_Dashboard.pbix)", H1),
 table([["Page", "Use it to..."], ["Overview", "Read the headline cards (max fire power, detections in the last 24 h, average power, critical alerts), the daily trend and detections by hotspot level"], ["Hotspots", "See the map (zoom to Africa) and the cell table; bubble colour = hotspot level"], ["Detections and Alerts", "Hour-of-day chart, alert list, latitude/longitude plot"], ["Trends & Anomalies", "Daily fire power, hourly pattern, anomaly check, change versus the previous week (all NEW: only 5 days of data)"], ["Monitoring", "Pipeline health and the 12 data-quality checks"], ["Data Detail", "Filter detections with four slicers and read matching cards"]], [4, 13]),
 *bullets(["Slicers: Confidence, Day/Night, FRP class, Grid cell on Data Detail; Confidence and Day/Night are synced with Hotspots. The Overview cards ignore slicers.", "Click a bubble, bar or row to cross-filter; click again to clear.", "Opening the file: it reads Nasa Dashboard Africa.xlsx from C:\\Users\\VICTUS\\Downloads\\Fire_Radar_Desktop. On another computer put the workbook there or change each query's Source.", "Refresh: Home &gt; Refresh after replacing the workbook with a new export."]),
 P("3. HTML dashboard (Dashboard/NASA_FireRadar_Dashboard.html)", H1),
 P("Open it in any browser, no internet needed. It has the same headline numbers, daily chart, hotspot levels, FRP classes, hour-of-day chart, a map of Africa (bubbles = 0.25° cells), the top 12 hotspot cells and the 12 most recent alerts. Hover over a bubble for its detection count and strongest detection."),
 P("4. Reading the numbers", H1),
 table([["Term", "Meaning"], ["FRP (MW)", "Fire radiative power: heat released by the pixel; higher = more intense"], ["Confidence", "Satellite's own rating: low / nominal / high"], ["Hotspot level", "Critical, High, Moderate, Low per 0.1° cell (rule in the documentation)"], ["Alert", "Raised when a detection or a 1-hour cluster crosses a threshold"], ["Hours", "UTC"]], [4, 13]),
 P("5. Cautions", H1), *bullets(["Only 5 days: no weekly trend and no anomaly flags yet.", "The data is a snapshot from a one-off load, so the Monitoring throughput indicators are not meaningful.", "Detections are thermal anomalies, not confirmed wildfires."])]
build(ROOT + '/User_Manual.pdf', "User Manual", "Fire Radar - Africa", m)
# ---- Testing report ----
def trows(L):
    r = [["ID", "Test", "Expected", "Actual", "Status"]]
    for x in L: r.append([x['id'], x['name'] + ((" (" + x['note'] + ")") if x.get('note') else ''), x['expected'][:150], x['actual'][:170], "<b>%s</b>" % x['status']])
    return table(r, [1.2, 6, 3.6, 4.6, 1.5], font=7)
H = [["ID", "Test", "Result", "Status"]] + [[x['id'].split()[0], x['id'].split(' ',1)[1] if ' ' in x['id'] else '', x['detail'][:150], "<b>PASS</b>" if x['ok'] else "<b>FAIL</b>"] for x in TH]
PB = [["PB-A1", "Open PowerBI_Dashboard_Africa.pbix in Power BI Desktop", "Opens; 6 pages", "Opened; 6 pages", "PASS"],
 ["PB-A2", "Repoint the 12 queries from the OneDrive workbook to the Africa workbook; Close &amp; Apply", "12 tables load (142,080 rows in v_fire_detections)", "Loaded without error", "PASS"],
 ["PB-A3", "Overview cards after refresh", "Max FRP 817.79; detections 24 h 43,739; avg 8.28; critical alerts 3,478", "817.79; 44K; 8.28; 3K (cards round)", "PASS"],
 ["PB-A4", "Hotspots page", "Detections 142,080; total FRP 1,176,281.14; map shows Africa", "142,080; 1,176,281.14; points over Africa (world zoom)", "PASS"],
 ["PB-A5", "Detections and Alerts page", "Alerts listed; hours in UTC; scatter over Africa", "As expected", "PASS"],
 ["PB-A6", "Trends &amp; Anomalies page", "Daily fire power 5-9 Dec; anomaly table INSUFFICIENT_BASELINE; all cells NEW", "As expected. A title said 'Cairo time' and was changed to UTC", "PASS (after fix)"],
 ["PB-A7", "Monitoring page", "11 indicators; 0 failing rows; 12 checks", "11; 0; 12", "PASS"],
 ["PB-A8", "Data Detail page", "142K detections; avg 8.28; max 817.79; TI4 367", "142K; 8.28; 817.79; 367.00", "PASS"],
 ["PB-A9", "Save from Desktop", "File saved", "Saved (11 MB, data embedded)", "PASS"]]
t = [P("1. Scope", H1),
 P(f"<b>Suite A:</b> {sum(x['status']=='PASS' for x in TA)} of {len(TA)} pass. <b>Suite H:</b> {sum(x['ok'] for x in TH)} of {len(TH)} pass. <b>Power BI Desktop (PB-A):</b> 9 manual checks, 9 pass (one title fixed). Nothing was marked as passed without being run."),
 *bullets(["Suite A recomputes every figure from the raw NASA CSV with pandas (independent of the warehouse code) and compares it with the live PostgreSQL views, the exported CSVs and the workbook (Supporting/supporting_scripts/tests_africa.py).",
  "Suite H drives the HTML dashboard in headless Chrome (tests_html.py).",
  "<b>Not tested:</b> the Power BI Service, scheduled refresh, slicer behaviour on the Africa data, and a real Kafka/Spark run (the warehouse is a Python port of the Spark job, see Documentation section 7). The earlier Egypt-era suites are archived in Supporting/archive_egypt/ and are not claimed for this data."]),
 P("2. Suite A - warehouse, views and exports", H1), trows(TA),
 P("3. Power BI Desktop checks", H1), table([["ID", "Check", "Expected", "Observed", "Status"]] + PB, [1.2, 5.2, 4.2, 4.5, 1.8], font=7),
 P("4. Suite H - HTML dashboard", H1), table(H, [1.3, 6.2, 7.5, 2], font=7),
 P("5. Known limits", H1), *bullets(LIMITS[:6])]
build(ROOT + '/Testing_Report.pdf', "Testing Report", "Fire Radar - Africa, 5-9 Dec 2026", t)
print('ok')
