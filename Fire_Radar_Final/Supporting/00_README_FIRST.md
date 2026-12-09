# Fire Radar - Africa - Final Delivery (data 5-9 Dec 2026)

Real data: **142,080** NASA FIRMS VIIRS (NOAA-20) detections over Africa (box -35..38 N, -18..52 E), 5-9 Dec 2026; latest detection 9 Dec 14:05 UTC (9 Dec is a partial day).

## Contents
| Item | What it is |
|---|---|
| Dashboard/NASA_FireRadar_Dashboard.html | Offline interactive dashboard (map of Africa, 0.25° cells), 19/19 tests pass. Deploy: copy it as `index.html` into the Vercel folder and run `npx vercel --prod`. |
| PowerBI_Dashboard.pbix | Power BI report, 6 pages, refreshed on the Africa data and saved from Desktop. Reads `Source_Data/Nasa Dashboard Africa.xlsx` from `C:\Users\VICTUS\Downloads\Fire_Radar_Desktop\` (see limit 6). |
| Source_Data/ | 12 view exports (CSV, UTC) + `Nasa Dashboard Africa.xlsx` (12 sheets named after the views) |
| analytics.sql | 12 views + 14 KPI queries (schema `analytics`), Africa data-quality bounds |
| Dashboard_Documentation.pdf, User_Manual.pdf, Presentation.pptx, Testing_Report.pdf | Documentation, manual, 8 slides, tests (Suite A 20/20, Suite H 19/19, Power BI Desktop checks 9/9) |
| PowerBI_BuildKit/ | Original build specification (written for the Egypt design; the report as built is smaller) |
| Supporting/ | Scripts: `build_africa_warehouse.py`, `make_xlsx.py`, `tests_africa.py`, `tests_html.py`, `slim_dashboard.py`, `build_docs.py`, refresh scripts; `archive_egypt/` = old Egypt-era test records (not claimed for this data) |

## Refresh with newer data
1. `docker compose up -d`, unpause and trigger the Airflow DAG, run Spark once.
2. Apply `analytics.sql`, export the 12 views as CSV (`\copy (SELECT * FROM analytics.<view>) TO STDOUT WITH CSV HEADER`).
3. `python Supporting/supporting_scripts/make_xlsx.py` to rebuild the workbook; replace the file Power BI reads; Home > Refresh.
4. HTML: `gen_data.py` turns the CSVs into the data object; `slim_dashboard.py` injects it into the dashboard page (it expects the page and `D.json` in its working folder, paths are at the top of the script). `template.html`/`build_html.py` are the older Egypt-era full-point version, kept for reference.

## Honest limits
1. Only 5 days: no week-over-week change (every cell is NEW), anomaly flags are only INSUFFICIENT_BASELINE / PARTIAL_DAY.
2. NOAA-20 only: VIIRS_SNPP_NRT returned no rows for Africa on 9 Dec.
3. The warehouse was built by a **Python port of the Spark job**, not a live Kafka/Spark run (the NASA host was unreachable from the build environment; the raw CSV was downloaded in a browser on the team laptop). Verified against pandas (Suite A), not against Spark. Rounded-zero grid labels ("0.0") are an assumption.
4. Pipeline-health throughput (`v_ingest_hourly`, rows per hour, ingestion lag) reflects the one-off bulk load, not the live pipeline.
5. HTML map shows 0.25° cells (7,846 bubbles); totals equal the full data. Alerts: 12 most recent of 14,104.
6. Power BI: source is a local path (change it on another computer); map opens at world zoom (zoom to Africa); not tested in the Power BI Service or with slicers on the Africa data.
7. Thermal detections are not confirmed fires.
8. SECURITY: the FIRMS map key was pasted in chat: change it. Never distribute `.env` (none is in this package).
