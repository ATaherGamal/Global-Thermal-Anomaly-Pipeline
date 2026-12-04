# Fire Radar - Final Delivery (data refreshed 4 Dec 2026)

Real data: **304** NASA FIRMS VIIRS detections over Egypt, **28 Nov - 3 Dec 2026** (latest detection 3 Dec 10:55 UTC). The dashboard numbers are a snapshot of the 12 SQL views at that moment; the pipeline itself keeps running, but nothing pushes new data into Power BI automatically (see "How to refresh").

## Contents
| Item | What it is | Data in it |
|---|---|---|
| Dashboard/NASA_FireRadar_Dashboard.html | Interactive HTML dashboard, one offline file | **3 Dec snapshot (304 rows)**, 12 tests passed (Suite H) |
| PowerBI_Dashboard.pbix | Power BI report, 6 pages (Overview, Hotspots with real map, Detections and Alerts, Trends & Anomalies, Monitoring, Data Detail) | **3 Dec snapshot (304 rows)**, downloaded from the refreshed Service copy |
| Source_Data/ | The 12 view exports (CSV) and `Nasa Dashboard.xlsx` (same 12 sheets, same columns as the original workbook) | 3 Dec snapshot (304 rows) |
| analytics.sql | 12 views + 14 KPI queries (schema `analytics`) | Applied to the live warehouse on 4 Dec, no errors |
| Dashboard_Documentation.pdf, User_Manual.pdf, Presentation.pptx | Documentation, manual, 11 slides | Findings updated to 304 rows / 3 Dec |
| Testing_Report.pdf | SQL-side tests (2 Dec snapshot), Power BI Service tests PB01-PB11, HTML tests H01-H12 (3 Dec data) | See section 2d |
| PowerBI_BuildKit/, Supporting/ | Build specification, scripts, figures, refresh scripts | - |

## How to refresh with newer data
1. Start Docker Desktop, then in the project folder run `docker compose up -d`.
2. Un-pause and trigger the Airflow DAG: `docker compose exec -T airflow-scheduler airflow dags unpause nasa_fire_kafka_ingestion`, then `... dags trigger nasa_fire_kafka_ingestion`. (It was paused; that, and Docker being closed, is why data stopped on 2 Dec.)
3. Run Spark once: `docker compose --profile streaming run --rm spark-streaming --once`.
4. Apply `analytics.sql` once (it creates the schema `analytics` and the 12 views; it does not touch your tables), then export the 12 views as CSV (`\copy (SELECT * FROM analytics.<view>) TO STDOUT WITH CSV HEADER`).
5. HTML dashboard: `python Supporting/refresh_scripts/build_html.py <folder_with_csvs> out.html` (the template, map data and d3 bundle are in that folder).
6. Power BI: replace `FireRadar_AllTables (1).xlsx` in OneDrive (the file the model reads) with a new workbook of the same sheets, then Refresh now on the semantic model (re-enter the data source credentials first if the refresh reports "missing credentials").

## Honest limits
1. The .pbix was opened in Power BI Desktop on 4 Dec: it loaded with all 6 pages and the Overview cards showed 50.21 / 65 / 2.40. It was then saved from Desktop after the six DAX measures were added to v_fire_detections. In Desktop the Overview and Data Detail cards (Max FRP, Avg FRP, Detections) were bound to the saved measures and the Hotspots map and table were made to follow the Confidence / Day-Night slicers (tests PB14-PB16). A refresh from Desktop (Home > Refresh, organisational sign-in to the OneDrive file) ran once without error and left the figures unchanged (PB18); the refreshed state was not saved into the packaged file.
2. **PowerBI_Dashboard.pbix is the file downloaded from the refreshed V6 in the Service on 4 Dec**: 6 pages, 34 visuals, cross-page sync groups kept; it carries the 3 Dec data (304 rows; checked in the Service: Overview 50.21 / 65 / 2.40, Data Detail 304). The data inside the file's model could not be inspected offline here. Changed source data reaching the visuals was tested on the original report and on V6 (PB10, PB11). The model reads `FireRadar_AllTables (1).xlsx` in the root of the owner's OneDrive (replaced with the 304-row workbook; Source_Data/Nasa Dashboard.xlsx has the same content); V6 needed its credentials re-entered (OAuth2) before it could refresh. The packaged file is the Desktop-saved copy (see item 1), which contains the six measures. In the Service, the same measures were saved into V6 (PB12) and a daily refresh at 01:00 UTC was enabled (PB13; no gateway needed, first scheduled run not observed). The schedule is a Service setting and is not stored in the .pbix.
3. Four slicers on Data Detail; Confidence and Day/Night are synced with a second pair on Hotspots (test PB08) and now drive the Hotspots card, map and table too, through the measures Detections by Grid / Total FRP by Grid (PB16: Night = 250 of 304). FRP class and Grid cell slicers exist on Data Detail only. All four slicers were tested against the CSV and matched. The (Blank) entry at the top of each slicer is harmless.
4. Report-level DAX measures did not resolve in the Service; they work in the .pbix saved from Desktop. Five cards use them (Overview Max FRP and Avg FRP; Data Detail Detections, Average FRP, Max FRP). Other cards keep built-in aggregations on purpose: 'Detections (24h)' = 65 is a different quantity from [Detections] = 304. The measures are in PowerBI_BuildKit/03b_Measures_AsBuilt.dax (+ Detections by Grid and Total FRP by Grid, defined only in the .pbix) and passed as a DAX query (PB09). The Hotspots map was a Bing Maps visual with a 'being retired' notice; it was upgraded to the Azure Maps visual in Desktop (PB17). Azure Maps must be allowed by the tenant for the Service to show it (not checked).
5. SQL tests: the raw warehouse dump is not available, so suites R and S were not re-run; suite Q (Testing Report 2e, Supporting/supporting_scripts/tests_304.py, 13 of 13 pass) rebuilds the raw tables from the exported CSVs and compares 10 views with the real-DB exports; v_data_quality and v_pipeline_health were not compared.
6. PowerBI_BuildKit/ describes the original, larger design; the report as built is smaller (Dashboard_Documentation.pdf says so).
7. Only 6 days of data: week-over-week and anomaly flags are not meaningful yet (the anomaly rule needs 6 baseline days, i.e. 7 days of data). The latest day (3 Dec) is partial (8 detections, data ends 10:55 UTC).
8. A single 50.21 MW detection on 3 Dec (cell 29.9_30.6, nominal confidence, one pixel) is the new maximum. It should be checked before being read as a fire.
9. VIIRS detections are thermal anomalies, not confirmed wildfires. About 5% of points fall in neighbouring countries (rectangular query area; measured on the first 246).
10. The SQL-side suites R and S were run on the 2 Dec snapshot and a synthetic fixture; on the 304 rows only suite Q (item 5) was run.
11. SECURITY: rotate the FIRMS map key and the Airflow Fernet key that were shared. Never distribute the .env file.
12. Extra copies of the report (Complete, Final, V3, V4, V5, V6) exist in My workspace from testing.
