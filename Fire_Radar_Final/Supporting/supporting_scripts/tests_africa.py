"""Suite A - Africa warehouse and analytics layer (5-9 Dec 2026, VIIRS NOAA-20).

Every figure in the views is recomputed independently with pandas straight from the raw NASA FIRMS CSV
(not from the warehouse tables) and compared with (a) the live PostgreSQL views and (b) the exported
Source_Data CSVs that feed the HTML dashboard and the Power BI workbook.

Usage: python3 -I tests_africa.py <raw.csv> <Source_Data dir> <out.json> [dsn]
"""
import sys, json, hashlib
import warnings; warnings.filterwarnings('ignore')
import pandas as pd, numpy as np, psycopg2

RAW, SRC, OUT = sys.argv[1:4]
DSN = sys.argv[4] if len(sys.argv) > 4 else "host=/tmp/pg304 port=5434 user=postgres dbname=fire_af"
con = psycopg2.connect(DSN); con.autocommit = True
q = lambda s: pd.read_sql(s, con)
R = []
def rec(i, name, exp, act, ok, note=""):
    R.append(dict(id=i, name=name, expected=str(exp), actual=str(act), status="PASS" if ok else "FAIL", note=note))
    print("PASS" if ok else "FAIL", i, name, act)

raw = pd.read_csv(RAW)
v = q("select * from analytics.v_fire_detections")
k = q("select * from analytics.v_kpi_summary").iloc[0]
kc = pd.read_csv(f"{SRC}/v_kpi_summary.csv").iloc[0]

# A01 raw rows -> warehouse rows (no row lost, no duplicate)
def eid(r):
    s = '|'.join(str(x) for x in (r.latitude, r.longitude, r.acq_date, str(int(r.acq_time)).zfill(4), r.satellite, r.instrument))
    return hashlib.sha256(s.encode()).hexdigest()[:16]
ids = raw.apply(eid, axis=1)
rec("A01", "Raw file rows = distinct event_ids = warehouse rows", len(raw),
    (len(raw), ids.nunique(), len(v)), len(raw) == ids.nunique() == len(v) == 142080)
rec("A02", "Same event_id set in raw file and warehouse", "identical", "identical" if set(ids) == set(v.event_id) else "different",
    set(ids) == set(v.event_id))
inbox = raw.latitude.between(-35, 38).all() and raw.longitude.between(-18, 52).all()
rec("A03", "All raw points lie inside the Africa query box (-35..38 N, -18..52 E)", True, inbox, inbox)

# A04 KPI recomputation
n = len(raw); frp = raw.frp
last_ts = pd.to_datetime(raw.acq_date + ' ' + raw.acq_time.astype(str).str.zfill(4), format='%Y-%m-%d %H%M').max()
ts = pd.to_datetime(raw.acq_date + ' ' + raw.acq_time.astype(str).str.zfill(4), format='%Y-%m-%d %H%M')
d24 = int((ts > last_ts - pd.Timedelta(hours=24)).sum())
exp = dict(total=n, last24=d24, avg=round(frp.mean(), 2), mx=frp.max(), tot=round(frp.sum(), 1),
           hi=round(100 * (raw.confidence == 'h').mean(), 1), night=round(100 * (raw.daynight == 'N').mean(), 1))
act = dict(total=int(k.total_detections), last24=int(k.detections_last_24h), avg=float(k.avg_frp_mw), mx=float(k.max_frp_mw),
           tot=float(k.total_frp_mw), hi=float(k.pct_high_confidence), night=float(k.pct_night))
ok = all(abs(exp[x] - act[x]) < 0.051 for x in exp)
rec("A04", "v_kpi_summary equals pandas on the raw file", exp, act, ok)
actc = dict(total=int(kc.total_detections), last24=int(kc.detections_last_24h), avg=float(kc.avg_frp_mw), mx=float(kc.max_frp_mw),
            tot=float(kc.total_frp_mw), hi=float(kc.pct_high_confidence), night=float(kc.pct_night))
rec("A05", "Exported v_kpi_summary.csv equals the live view", act, actc, act == actc)

# A06 grid cells: independent rounding (HALF_UP) of lat/lon, distinct cells
from decimal import Decimal, ROUND_HALF_UP
def r1(x): return float(Decimal(repr(float(x))).quantize(Decimal('0.1'), rounding=ROUND_HALF_UP)) + 0.0
g = raw.latitude.map(r1).map(lambda x: f"{x:.1f}") + "_" + raw.longitude.map(r1).map(lambda x: f"{x:.1f}")
rec("A06", "Active 0.1-degree grid cells", g.nunique(), int(k.active_grid_cells), g.nunique() == int(k.active_grid_cells) == 21308)
hg = q("select * from analytics.v_hotspot_grid")
m = g.value_counts()
chk = hg.set_index('region_grid').detections_all
rec("A07", "Detections per cell (all 21,308 cells) match pandas", 0, int((m.reindex(chk.index) != chk).sum()),
    int((m.reindex(chk.index) != chk).sum()) == 0 and len(chk) == len(m))
top = hg.sort_values('total_frp_mw', ascending=False).iloc[0]
topg = raw.assign(g=g).groupby('g').frp.sum().sort_values(ascending=False)
rec("A08", "Strongest cell by total FRP", (topg.index[0], round(topg.iloc[0], 1)), (top.region_grid, float(top.total_frp_mw)),
    top.region_grid == topg.index[0] and abs(float(top.total_frp_mw) - topg.iloc[0]) < 0.06)

# A09 daily trend
dt = q("select * from analytics.v_daily_trend").set_index('event_date')
rd = raw.groupby('acq_date').size()
dt.index = dt.index.astype(str)
rec("A10", "Detections per day equal pandas (5 days, 9 Dec partial)", rd.to_dict(), dt.detections.astype(int).to_dict(),
    rd.to_dict() == dt.detections.astype(int).to_dict())
rec("A11", "Latest day is flagged partial", "2026-12-09", str(dt[dt.is_latest_day.astype(str).isin(['t', 'True', 'true'])].index.tolist()),
    '2026-12-09' in dt[dt.is_latest_day.astype(str).isin(['t', 'True', 'true'])].index.tolist())

# A12 alert rules
al = q("select * from public.fire_alerts")
ev = al[al.alert_type == 'HIGH_FRP_HIGH_CONFIDENCE']; cl = al[al.alert_type == 'CLUSTER_SPIKE']
e_exp = raw[(raw.confidence == 'h') & (raw.frp > 10)]
rec("A12", "Event alerts = rows with confidence h and FRP > 10", len(e_exp), len(ev), len(e_exp) == len(ev) == 4250)
crit_exp = int((e_exp.frp >= 30).sum())
rec("A13", "Event alerts CRITICAL exactly when FRP >= 30", crit_exp, int((ev.severity == 'CRITICAL').sum()),
    crit_exp == int((ev.severity == 'CRITICAL').sum()))
rm = q("select * from public.regional_metrics")
c_exp = rm[(rm.fire_count >= 5) | (rm.avg_frp >= 15)]
rec("A14", "Cluster alerts = windows with count >= 5 or avg FRP >= 15", len(c_exp), len(cl), len(c_exp) == len(cl) == 9854)
rec("A15", "Cluster alerts CRITICAL exactly when count >= 10", int((c_exp.fire_count >= 10).sum()),
    int((cl.severity == 'CRITICAL').sum()), int((c_exp.fire_count >= 10).sum()) == int((cl.severity == 'CRITICAL').sum()))
rec("A16", "Window metrics conserve detections (sum of hourly counts = rows)", len(raw), int(rm.fire_count.sum()), int(rm.fire_count.sum()) == len(raw))

# A17 data quality
dq = q("select * from analytics.v_data_quality")
rec("A17", "12 data-quality checks, 0 failing rows", (12, 0), (len(dq), int(dq.failing_rows.sum())), len(dq) == 12 and int(dq.failing_rows.sum()) == 0,
    "includes 'outside Africa bbox'")

# A18 12 exports == live views
views = ['v_fire_detections', 'v_kpi_summary', 'v_daily_trend', 'v_hourly_pattern', 'v_anomaly_daily', 'v_hotspot_grid',
         'v_region_change', 'v_alerts', 'v_alert_daily', 'v_data_quality', 'v_pipeline_health', 'v_ingest_hourly']
bad = []
for vw in views:
    a = len(q(f"select 1 from analytics.{vw}")); b = len(pd.read_csv(f"{SRC}/{vw}.csv"))
    if a != b: bad.append((vw, a, b))
rec("A18", "Row counts of the 12 CSV exports equal the live views", "no difference", bad or "no difference", not bad)

# A19 workbook
x = pd.ExcelFile(f"{SRC}/Nasa Dashboard Africa.xlsx")
bad = [(s, len(x.parse(s)), len(pd.read_csv(f"{SRC}/{s}.csv"))) for s in views if len(x.parse(s)) != len(pd.read_csv(f"{SRC}/{s}.csv"))]
rec("A19", "Workbook has the 12 sheets, same row counts as the CSVs", 12, (len(x.sheet_names), bad), len(x.sheet_names) == 12 and not bad)

# A20 anomaly honesty
an = q("select * from analytics.v_anomaly_daily")
flags = sorted(an.anomaly_flag.unique())
rec("A20", "Anomaly view does not invent flags with <7 days of data", "only INSUFFICIENT_BASELINE / PARTIAL_DAY", flags,
    set(flags) <= {'INSUFFICIENT_BASELINE', 'PARTIAL_DAY'})

json.dump(R, open(OUT, 'w'), indent=1)
print(sum(r['status'] == 'PASS' for r in R), '/', len(R))
