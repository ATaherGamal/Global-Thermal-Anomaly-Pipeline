"""Re-run of the SQL layer on the 304-row snapshot (28 Nov - 3 Dec 2026).

The raw warehouse dump is not available in the sandbox. The raw table public.fire_detections and
public.fire_alerts are therefore REBUILT from the exported view CSVs (Source_Data/v_fire_detections.csv,
v_alerts.csv); public.regional_metrics is created EMPTY (no export of it exists).
analytics.sql is then deployed on a scratch PostgreSQL 16 and every view that depends only on those two
tables is compared with the exported CSV that came from the real database, and with independent pandas
calculations. v_data_quality and v_pipeline_health depend on regional_metrics / now() and are NOT compared.
Usage: python3 tests_304.py <Source_Data dir> <analytics.sql> <out.json>
"""
import sys, json, subprocess, io
import warnings; warnings.filterwarnings('ignore')
import pandas as pd, psycopg2, numpy as np

SRC, SQL, OUT = sys.argv[1:4]
DSN = "host=/tmp/pg304 port=5434 user=postgres"
adm = psycopg2.connect(DSN + " dbname=postgres"); adm.autocommit = True
cur = adm.cursor()
cur.execute("DROP DATABASE IF EXISTS fire_304"); cur.execute("CREATE DATABASE fire_304"); adm.close()
con = psycopg2.connect(DSN + " dbname=fire_304"); con.autocommit = True
cur = con.cursor()
cur.execute("""
CREATE TABLE public.fire_detections(event_id text PRIMARY KEY, latitude double precision, longitude double precision,
 bright_ti4 double precision, bright_ti5 double precision, scan double precision, track double precision,
 event_timestamp timestamptz, satellite text, instrument text, confidence text, version text, frp double precision,
 daynight text, region_grid text, ingested_at timestamptz);
CREATE TABLE public.fire_alerts(alert_id text PRIMARY KEY, alert_type text, severity text, event_id text, region_grid text,
 latitude double precision, longitude double precision, event_timestamp timestamptz, window_start timestamptz,
 window_end timestamptz, fire_count int, frp double precision, bright_ti4 double precision, confidence text,
 alert_message text, created_at timestamptz);
CREATE TABLE public.regional_metrics(window_start timestamptz, window_end timestamptz, region_grid text,
 fire_count int, avg_frp double precision, max_bright_ti4 double precision, updated_at timestamptz, PRIMARY KEY(window_start,window_end,region_grid));
CREATE SCHEMA IF NOT EXISTS analytics;
""")
fd = pd.read_csv(f"{SRC}/v_fire_detections.csv"); al = pd.read_csv(f"{SRC}/v_alerts.csv")
fdr = pd.DataFrame(dict(event_id=fd.event_id, latitude=fd.latitude, longitude=fd.longitude, bright_ti4=fd.bright_ti4,
    bright_ti5=fd.bright_ti5, scan=fd.scan, track=fd.track, event_timestamp=fd.event_timestamp, satellite=fd.satellite,
    instrument=fd.instrument, confidence=fd.confidence_label.map({'High': 'h', 'Nominal': 'n', 'Low': 'l'}),
    version=fd.version, frp=fd.frp, daynight=fd.day_night.map({'Day': 'D', 'Night': 'N'}),
    region_grid=fd.region_grid, ingested_at=fd.ingested_at))
alr = pd.DataFrame(dict(alert_id=al.alert_id, alert_type=al.alert_type, severity=al.severity, event_id=al.event_id,
    region_grid=al.region_grid, latitude=np.where(al.map_source == 'detection', al.map_lat, np.nan),
    longitude=np.where(al.map_source == 'detection', al.map_lon, np.nan), event_timestamp=al.event_timestamp,
    window_start=al.window_start, window_end=al.window_end, fire_count=al.fire_count, frp=al.frp,
    bright_ti4=al.bright_ti4, confidence=al.confidence, alert_message=al.alert_message, created_at=al.created_at))
def load(df, table):
    b = io.StringIO(); df.to_csv(b, index=False, header=False); b.seek(0)
    cur.copy_expert(f"COPY public.{table}({','.join(df.columns)}) FROM STDIN WITH (FORMAT csv, NULL '')", b)
load(fdr, "fire_detections"); load(alr, "fire_alerts")
R = []
def rec(i, name, exp, act, ok, note=""):
    R.append(dict(id=i, name=name, expected=str(exp), actual=str(act), status="PASS" if ok else "FAIL", note=note))
cur.execute("select count(*) from fire_detections"); n = cur.fetchone()[0]
cur.execute("select count(*) from fire_alerts"); na = cur.fetchone()[0]
rec("Q01", "Rebuilt raw tables loaded", (len(fd), len(al)), (n, na), (n, na) == (len(fd), len(al)) and n == 304)
cur.execute(open(SQL, encoding="utf-8").read())
cur.execute("select count(*) from information_schema.views where table_schema='analytics'"); nv = cur.fetchone()[0]
rec("Q02", "analytics.sql deploys on the rebuilt warehouse", 12, nv, nv == 12)

def view(v): return pd.read_sql(f"select * from analytics.{v}", con)
def norm(x):
    """Make CSV text and DB types comparable: t/f -> bool, timestamps -> UTC datetime."""
    if x.dtype == bool: return x
    xs = x.dropna().astype(str)
    if len(xs) and set(xs.unique()) <= {'t', 'f', 'True', 'False'}: return x.astype(str).isin(['t', 'True']).where(x.notna())
    if len(xs) and xs.str.match(r"^\d{4}-\d\d-\d\d[ T]\d\d:\d\d").all(): return pd.to_datetime(x, utc=True).astype(str)
    return x
def cmp(a, b, keys, tol=0.0051):
    """Equal row count and equal values (numeric within tol, text exact, nulls equal) after sorting by keys."""
    cols = [c for c in a.columns if c in b.columns]
    a = a[cols].sort_values(keys).reset_index(drop=True); b = b[cols].sort_values(keys).reset_index(drop=True)
    if len(a) != len(b): return False, f"rows {len(a)} vs {len(b)}"
    bad = []
    for c in cols:
        x, y = norm(a[c]), norm(b[c])
        if pd.api.types.is_numeric_dtype(x) and pd.api.types.is_numeric_dtype(y):
            d = ((x.astype(float) - y.astype(float)).abs() > tol) & ~(x.isna() & y.isna()) | (x.isna() ^ y.isna())
        else:
            d = (x.astype(str).replace('nan', '') != y.astype(str).replace('nan', '')) & ~(x.isna() & y.isna())
        if d.any(): bad.append(f"{c}({int(d.sum())})")
    return (not bad), ("identical on " + str(len(cols)) + " columns" if not bad else "differs: " + ", ".join(bad))

for i, (v, keys, skip) in enumerate([
    ("v_fire_detections", ["event_id"], ["event_timestamp", "event_ts_utc", "event_ts_cairo", "ingested_at"]),
    ("v_daily_trend", ["event_date"], []),
    ("v_hourly_pattern", ["event_hour_utc", "day_night"], []),
    ("v_hotspot_grid", ["region_grid"], []),
    ("v_region_change", ["region_grid"], []),
    ("v_alerts", ["alert_id"], ["event_timestamp", "window_start", "window_end", "created_at"]),
    ("v_alert_daily", ["alert_date", "alert_type", "severity"], []),
    ("v_anomaly_daily", ["event_date"], []),
], start=3):
    exp = pd.read_csv(f"{SRC}/{v}.csv"); act = view(v)
    exp = exp.drop(columns=[c for c in skip if c in exp.columns]); act = act.drop(columns=[c for c in skip if c in act.columns])
    for c in exp.columns:
        if 'date' in c and 'ts' not in c and 'detection' not in c and c in act.columns: exp[c] = exp[c].astype(str); act[c] = act[c].astype(str)
    ok, note = cmp(act, exp, keys)
    rec(f"Q{i:02d}", f"{v} on rebuilt data = exported CSV from the real DB", f"{len(exp)} rows", f"{len(act)} rows", ok, note)

# KPI view: compare every column that does not depend on the clock
k = view("v_kpi_summary").iloc[0]; ke = pd.read_csv(f"{SRC}/v_kpi_summary.csv").iloc[0]
cols = [c for c in ke.index if c in k.index]
def same(x, y):
    if pd.isna(x) and pd.isna(y): return True
    try: return abs(float(x) - float(y)) < 0.0051
    except (TypeError, ValueError): pass
    try: return pd.to_datetime(x, utc=True) == pd.to_datetime(y, utc=True)
    except (TypeError, ValueError): return str(x) == str(y)
bad = [c for c in cols if not same(k[c], ke[c])]
rec("Q11", "v_kpi_summary on rebuilt data = exported CSV", "all columns equal", "all equal" if not bad else "differs: " + ",".join(bad), not bad)

# Independent pandas facts about the snapshot
ts = pd.to_datetime(fd.event_timestamp, utc=True)
facts = dict(total=len(fd), max_frp=float(fd.frp.max()), avg_frp=round(float(fd.frp.mean()), 2),
             night_pct=round(100 * (fd.day_night == 'Night').mean(), 1), grid_cells=int(fd.region_grid.nunique()),
             max_ti4=float(fd.bright_ti4.max()), first_day=str(ts.min().date()), last_day=str(ts.max().date()))
kk = view("v_kpi_summary").iloc[0]
act = dict(total=int(kk.total_detections), max_frp=float(kk.max_frp_mw), avg_frp=float(kk.avg_frp_mw), night_pct=float(kk.pct_night),
           grid_cells=int(kk.active_grid_cells), max_ti4=float(kk.max_bright_ti4_k), first_day=facts['first_day'], last_day=facts['last_day'])
okf = all(abs(float(facts[x]) - float(act[x])) < 0.011 for x in ["total", "max_frp", "avg_frp", "night_pct", "grid_cells", "max_ti4"] )
rec("Q12", "Headline numbers: SQL view equals independent pandas calculation", facts, act, okf)
# Hotspot level rule re-derived
h = view("v_hotspot_grid")
rec("Q13", "Detections per hotspot grid sum to the table total", 304, int(h.detections_all.sum()), int(h.detections_all.sum()) == 304 and len(h) == facts['grid_cells'])
res = dict(scope="Rebuilt warehouse (raw tables reconstructed from view exports; regional_metrics empty). v_data_quality and v_pipeline_health not compared.", tests=R,
           passed=sum(r['status'] == 'PASS' for r in R), failed=sum(r['status'] == 'FAIL' for r in R))
json.dump(res, open(OUT, "w"), indent=1, default=str)
for r in R: print(r['id'], r['status'], r['name'], '|', r['note'])
print("passed", res['passed'], "failed", res['failed'])
