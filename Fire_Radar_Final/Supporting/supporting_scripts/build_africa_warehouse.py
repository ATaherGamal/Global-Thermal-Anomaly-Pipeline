"""Africa warehouse builder: Python port of spark_streaming/transformations.py + postgres_sink.py.

Input  : raw FIRMS CSV (VIIRS_NOAA20_NRT, bbox -18,-35,52,38)
Output : tables fire_detections, regional_metrics, fire_alerts (schema from db/init.sql)
Usage  : python3 build_africa_warehouse.py <raw.csv> <init.sql> "<dsn>"

Each step mirrors the Spark job (same thresholds as spark_streaming/config.py):
  * event_id        : producer.make_event_id (sha256 of lat|lon|acq_date|acq_time(4)|satellite|instrument)[:16]
  * event_timestamp : acq_date + zero-padded acq_time, UTC
  * bounds filter   : lat -35..38, lon -18..52 (config.py), non-null event_id / lat / lon / timestamp
  * region_grid     : "%.1f_%.1f" of lat/lon rounded HALF_UP (Spark F.round); a rounded zero is always "0.0"
  * dedup           : on (event_id, event_timestamp)
  * regional_metrics: 1-hour tumbling window per region_grid: count, avg(frp), max(bright_ti4)
  * event alerts    : confidence = 'h' and frp > 10 ; CRITICAL when frp >= 30
  * cluster alerts  : fire_count >= 5 or avg_frp >= 15 ; CRITICAL when fire_count >= 10
"""
import hashlib
import sys
from decimal import ROUND_HALF_UP, Decimal

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

MIN_LAT, MAX_LAT, MIN_LON, MAX_LON = -35.0, 38.0, -18.0, 52.0
HIGH_FRP, CLUSTER_COUNT, CLUSTER_AVG = 10.0, 5, 15.0


def make_event_id(lat, lon, acq_date, acq_time, sat, inst):
    raw = '|'.join(str(p) for p in (lat, lon, acq_date, str(int(acq_time)).zfill(4), sat, inst))
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()[:16]


def round1(x):
    """Spark F.round(x, 1): BigDecimal HALF_UP, then toDouble. BigDecimal has no negative zero,
    so a value such as -0.03 becomes 0.0 (not -0.0) and the grid label is "0.0"."""
    d = Decimal(repr(float(x))).quantize(Decimal('0.1'), rounding=ROUND_HALF_UP)
    return float(d) + 0.0


def main(raw_csv, init_sql, dsn):
    df = pd.read_csv(raw_csv, dtype={'acq_time': 'Int64'})
    n_raw = len(df)
    df['event_id'] = [make_event_id(*r) for r in zip(df.latitude, df.longitude, df.acq_date,
                                                    df.acq_time, df.satellite, df.instrument)]
    df['event_timestamp'] = pd.to_datetime(df.acq_date + ' ' + df.acq_time.astype(str).str.zfill(4),
                                           format='%Y-%m-%d %H%M', utc=True)
    ok = (df.latitude.between(MIN_LAT, MAX_LAT) & df.longitude.between(MIN_LON, MAX_LON)
          & df.event_id.notna() & df.event_timestamp.notna())
    df = df[ok].copy()
    df['region_grid'] = ['%.1f_%.1f' % (round1(a), round1(b)) for a, b in zip(df.latitude, df.longitude)]
    df = df.drop_duplicates(['event_id', 'event_timestamp'])
    print('raw', n_raw, 'after clean+dedup', len(df))
    # the warehouse key is event_id only (ON CONFLICT (event_id)): keep the last occurrence
    df = df.drop_duplicates('event_id', keep='last')
    print('unique event_id', len(df))

    # regional_metrics
    df['window_start'] = df.event_timestamp.dt.floor('1h')
    m = (df.groupby(['window_start', 'region_grid'])
           .agg(fire_count=('event_id', 'size'), avg_frp=('frp', 'mean'), max_bright_ti4=('bright_ti4', 'max'))
           .reset_index())
    m['window_end'] = m.window_start + pd.Timedelta(hours=1)

    # event alerts
    e = df[(df.confidence.str.lower() == 'h') & df.frp.notna() & (df.frp > HIGH_FRP)].copy()
    ea = pd.DataFrame({
        'alert_id': 'event_' + e.event_id, 'alert_type': 'HIGH_FRP_HIGH_CONFIDENCE',
        'severity': ['CRITICAL' if f >= HIGH_FRP * 3 else 'HIGH' for f in e.frp],
        'event_id': e.event_id, 'region_grid': e.region_grid, 'latitude': e.latitude, 'longitude': e.longitude,
        'event_timestamp': e.event_timestamp, 'window_start': pd.NaT, 'window_end': pd.NaT,
        'fire_count': 1, 'frp': e.frp, 'bright_ti4': e.bright_ti4, 'confidence': e.confidence,
        'alert_message': ['High-confidence fire in grid %s with FRP=%.2f MW (threshold > %.1f MW)' % (g, f, HIGH_FRP)
                          for g, f in zip(e.region_grid, e.frp)]})
    c = m[(m.fire_count >= CLUSTER_COUNT) | (m.avg_frp >= CLUSTER_AVG)].copy()
    ca = pd.DataFrame({
        'alert_id': 'cluster_' + c.region_grid + '_' + c.window_start.dt.strftime('%Y%m%d%H%M'),
        'alert_type': 'CLUSTER_SPIKE',
        'severity': ['CRITICAL' if n >= CLUSTER_COUNT * 2 else 'HIGH' for n in c.fire_count],
        'event_id': None, 'region_grid': c.region_grid, 'latitude': None, 'longitude': None,
        'event_timestamp': c.window_end, 'window_start': c.window_start, 'window_end': c.window_end,
        'fire_count': c.fire_count, 'frp': c.avg_frp, 'bright_ti4': c.max_bright_ti4, 'confidence': None,
        'alert_message': ['Fire cluster spike in grid %s: %d detections, avg FRP=%.2f MW' % (g, n, 0.0 if pd.isna(a) else a)
                          for g, n, a in zip(c.region_grid, c.fire_count, c.avg_frp)]})
    alerts = pd.concat([ea, ca], ignore_index=True)
    print('metrics', len(m), 'event alerts', len(ea), 'cluster alerts', len(ca))

    def rows(frame, cols):
        out = []
        for t in frame[cols].itertuples(index=False):
            out.append(tuple(None if (v is None or (not isinstance(v, str) and pd.isna(v))) else
                             (v.to_pydatetime() if isinstance(v, pd.Timestamp) else
                              (v.item() if hasattr(v, 'item') else v)) for v in t))
        return out

    conn = psycopg2.connect(dsn)
    cur = conn.cursor()
    cur.execute(open(init_sql).read())
    cur.execute('TRUNCATE fire_detections, regional_metrics, fire_alerts')
    dcols = ['event_id', 'latitude', 'longitude', 'bright_ti4', 'bright_ti5', 'scan', 'track', 'event_timestamp',
             'satellite', 'instrument', 'confidence', 'version', 'frp', 'daynight', 'region_grid']
    execute_values(cur, 'INSERT INTO fire_detections (%s) VALUES %%s' % ','.join(dcols), rows(df, dcols), page_size=5000)
    mcols = ['window_start', 'window_end', 'region_grid', 'fire_count', 'avg_frp', 'max_bright_ti4']
    execute_values(cur, 'INSERT INTO regional_metrics (%s) VALUES %%s' % ','.join(mcols), rows(m, mcols), page_size=5000)
    acols = ['alert_id', 'alert_type', 'severity', 'event_id', 'region_grid', 'latitude', 'longitude', 'event_timestamp',
             'window_start', 'window_end', 'fire_count', 'frp', 'bright_ti4', 'confidence', 'alert_message']
    execute_values(cur, 'INSERT INTO fire_alerts (%s) VALUES %%s' % ','.join(acols), rows(alerts, acols), page_size=5000)
    conn.commit()
    for t in ('fire_detections', 'regional_metrics', 'fire_alerts'):
        cur.execute('SELECT COUNT(*) FROM ' + t)
        print(t, cur.fetchone()[0])
    conn.close()


if __name__ == '__main__':
    main(*sys.argv[1:4])
