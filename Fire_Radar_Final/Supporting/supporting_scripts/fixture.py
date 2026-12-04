"""SYNTHETIC TEST FIXTURE - NOT REAL NASA DATA. Loads into the scratch DB fire_warehouse_test only.
Mimics what the Spark job writes (same schema, same event_id / region_grid / alert rules) so the SQL
views and refresh behaviour can be tested. Seeded for reproducibility."""
import hashlib, random, sys, datetime as dt
import pandas as pd, psycopg2
from psycopg2.extras import execute_values
import os
DSN=os.environ.get("FIRE_DSN","host=/tmp port=5433 dbname=fire_warehouse_test user=fire_user")
random.seed(42)
CENTERS=[(27.17,31.01),(30.05,31.25),(25.7,32.6),(31.2,29.9),(29.5,31.2),(24.1,32.9),(28.1,30.7),(30.8,31.0)]
def mk(lat,lon,ts,frp,conf,t4=None,satellite='N',dn=None,ti5=290.0):
    et=f"{ts.hour*100+ts.minute}"
    eid=hashlib.sha256(f"{lat}|{lon}|{ts:%Y-%m-%d}|{ts.hour*100+ts.minute:04d}|{satellite}|VIIRS".encode()).hexdigest()[:16]
    return dict(event_id=eid,latitude=lat,longitude=lon,bright_ti4=t4 if t4 is not None else round(random.uniform(300,360),1),
        bright_ti5=ti5,scan=0.4,track=0.4,event_timestamp=ts,satellite=satellite,instrument='VIIRS',confidence=conf,
        version='2.0NRT',frp=frp,daynight=dn or ('D' if 7<=ts.hour<=15 else 'N'),
        region_grid=f"{round(lat,1):.1f}_{round(lon,1):.1f}")
def gen(day0,ndays,spike_day=None):
    rows=[]
    for d in range(ndays):
        day=day0+dt.timedelta(days=d)
        n=random.randint(6,14)+(40 if spike_day==d else 0)
        for _ in range(n):
            c=random.choice(CENTERS if spike_day!=d else CENTERS[:2])
            lat=round(c[0]+random.uniform(-.25,.25),5); lon=round(c[1]+random.uniform(-.25,.25),5)
            ts=dt.datetime(day.year,day.month,day.day,random.choice([0,1,10,11,12,22,23]),random.randint(0,59),tzinfo=dt.timezone.utc)
            frp=round(random.expovariate(1/6.0),2)
            rows.append(mk(lat,lon,ts,frp,random.choices(['l','n','h'],[1,6,3])[0]))
    return rows
def derive(rows):
    df=pd.DataFrame(rows).drop_duplicates('event_id')
    df['w']=df.event_timestamp.dt.floor('h')
    m=df.groupby(['w','region_grid']).agg(fire_count=('event_id','count'),avg_frp=('frp','mean'),max_bright_ti4=('bright_ti4','max')).reset_index()
    alerts=[]
    for r in df.itertuples():
        if r.confidence=='h' and r.frp is not None and r.frp>10:
            alerts.append((f"event_{r.event_id}",'HIGH_FRP_HIGH_CONFIDENCE','CRITICAL' if r.frp>=30 else 'HIGH',r.event_id,r.region_grid,r.latitude,r.longitude,r.event_timestamp,None,None,1,r.frp,r.bright_ti4,r.confidence,f"High-confidence fire in grid {r.region_grid} with FRP={r.frp:.2f} MW (threshold > 10.0 MW)"))
    for r in m.itertuples():
        if r.fire_count>=5 or r.avg_frp>=15:
            alerts.append((f"cluster_{r.region_grid}_{r.w:%Y%m%d%H%M}",'CLUSTER_SPIKE','CRITICAL' if r.fire_count>=10 else 'HIGH',None,r.region_grid,None,None,r.w+pd.Timedelta(hours=1),r.w,r.w+pd.Timedelta(hours=1),r.fire_count,r.avg_frp,r.max_bright_ti4,None,f"Fire cluster spike in grid {r.region_grid}: {r.fire_count} detections, avg FRP={r.avg_frp:.2f} MW"))
    return df,m,alerts
COLS=["event_id","latitude","longitude","bright_ti4","bright_ti5","scan","track","event_timestamp","satellite","instrument","confidence","version","frp","daynight","region_grid"]
def load(rows, ingested_at=None):
    df,m,alerts=derive(rows)
    con=psycopg2.connect(DSN); cur=con.cursor()
    execute_values(cur,f"INSERT INTO fire_detections ({','.join(COLS)}) VALUES %s ON CONFLICT (event_id) DO NOTHING",
        [tuple(None if pd.isna(v) else (v.to_pydatetime() if hasattr(v,'to_pydatetime') else v) for v in (r[c] for c in COLS)) for r in df.to_dict('records')])
    if ingested_at: cur.execute("UPDATE fire_detections SET ingested_at=%s WHERE ingested_at > now() - interval '1 minute'",(ingested_at,))
    execute_values(cur,"INSERT INTO regional_metrics (window_start,window_end,region_grid,fire_count,avg_frp,max_bright_ti4) VALUES %s ON CONFLICT (window_start,window_end,region_grid) DO UPDATE SET fire_count=EXCLUDED.fire_count",
        [(r.w.to_pydatetime(),(r.w+pd.Timedelta(hours=1)).to_pydatetime(),r.region_grid,int(r.fire_count),float(r.avg_frp),float(r.max_bright_ti4)) for r in m.itertuples()])
    execute_values(cur,"INSERT INTO fire_alerts (alert_id,alert_type,severity,event_id,region_grid,latitude,longitude,event_timestamp,window_start,window_end,fire_count,frp,bright_ti4,confidence,alert_message) VALUES %s ON CONFLICT (alert_id) DO NOTHING",
        [tuple(None if (isinstance(v,float) and pd.isna(v)) else (v.to_pydatetime() if hasattr(v,'to_pydatetime') else v) for v in a) for a in alerts])
    con.commit(); con.close(); return len(df),len(m),len(alerts)
if __name__=="__main__":
    base=dt.date(2026,11,10)
    rows=gen(base,20,spike_day=17)   # 20 days, spike on day 17
    print("loaded det/metrics/alerts:",load(rows))
