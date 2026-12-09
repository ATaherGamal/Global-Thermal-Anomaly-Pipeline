"""Executed test suite. Writes results to /home/claude/out/test_results.json. Scratch DB + SYNTHETIC fixture only."""
import json, datetime as dt, pandas as pd, psycopg2, fixture
con=psycopg2.connect(fixture.DSN); con.autocommit=True
def q(sql,*a):
    c=con.cursor(); c.execute(sql,a); return c.fetchall()
def df(sql): return pd.read_sql(sql,con)
R=[]
def rec(id,name,objective,inp,expected,actual,ok,issue=""):
    R.append(dict(id=id,name=name,objective=objective,input=inp,expected=str(expected),actual=str(actual),status="PASS" if ok else "FAIL",issue=issue))
raw=df("select * from fire_detections"); raw['event_timestamp']=pd.to_datetime(raw.event_timestamp,utc=True)
# T01 views exist
v=[r[0] for r in q("select table_name from information_schema.views where table_schema='analytics' order by 1")]
rec("T01","All 12 views exist","SQL views deploy on real schema","analytics.sql",12,len(v),len(v)==12)
# T02 KPI vs pandas
k=df("select * from analytics.v_kpi_summary").iloc[0]
anchor=raw.event_timestamp.max()
exp=dict(total=len(raw),h24=int((raw.event_timestamp>anchor-pd.Timedelta(hours=24)).sum()),d7=int((raw.event_timestamp>anchor-pd.Timedelta(days=7)).sum()),
 avgfrp=round(raw.frp.mean(),2),maxfrp=raw.frp.max(),pcth=round(100*(raw.confidence=='h').mean(),1),grids=raw.region_grid.nunique())
act=dict(total=int(k.total_detections),h24=int(k.detections_last_24h),d7=int(k.detections_last_7d),avgfrp=float(k.avg_frp_mw),maxfrp=float(k.max_frp_mw),pcth=float(k.pct_high_confidence),grids=int(k.active_grid_cells))
rec("T02","KPI view equals independent pandas calc","KPI recalculation correctness","266 synthetic detections",exp,act,all(abs(float(exp[x])-float(act[x]))<0.011 for x in exp))
# T03 daily trend sum
d=df("select * from analytics.v_daily_trend")
rec("T03","Daily trend totals reconcile","Sum of daily = total rows; spine gap-free",f"{len(raw)} rows",f"sum={len(raw)}, days={raw.event_timestamp.dt.date.nunique()}",f"sum={int(d.detections.sum())}, days={len(d)}",int(d.detections.sum())==len(raw) and len(d)==raw.event_timestamp.dt.date.nunique())
# T04 hotspot grid
h=df("select * from analytics.v_hotspot_grid")
rec("T04","Hotspot grid reconciles","Grid detections sum to total; coordinates inside Egypt bbox","view",f"sum={len(raw)}",f"sum={int(h.detections_all.sum())}",int(h.detections_all.sum())==len(raw) and h.centroid_lat.between(21.5,32).all() and h.centroid_lon.between(24.5,37).all())
# T05 grid centroid equals pandas
g=raw.groupby('region_grid').latitude.mean()
m=h.set_index('region_grid').centroid_lat
rec("T05","Grid centroid = mean of real coordinates","No fabricated coordinates","pandas groupby","max abs diff < 1e-9",f"{(g-m).abs().max():.2e}",(g-m).abs().max()<1e-9)
# T06 anomaly spike detected
a=df("select * from analytics.v_anomaly_daily where anomaly_flag='SPIKE'")
spikeday=dt.date(2026,11,10)+dt.timedelta(days=17)
rec("T06","Injected spike day flagged SPIKE","Anomaly rule detects a known anomaly",f"day {spikeday} +40 rows",f"{spikeday} in SPIKE days",list(a.event_date.astype(str)),spikeday in set(a.event_date))
# T07 alert views
al=df("select * from analytics.v_alerts")
rec("T07","Cluster alerts get map coordinates from grid centre","Alerts map-ready (no NULL map_lat/lon)","fire_alerts",0,int(al.map_lat.isna().sum()+al.map_lon.isna().sum()),al.map_lat.isna().sum()+al.map_lon.isna().sum()==0 and (al[al.alert_type=='CLUSTER_SPIKE'].map_source=='grid centre').all())
# T08 DQ clean baseline
dq=df("select * from analytics.v_data_quality")
bad=dq[dq.status!='OK']
rec("T08","DQ clean on well-formed data","No false positives on valid data","fixture",0,len(bad),len(bad)==0,"; ".join(bad.check_name))
# T09 DQ detection of injected defects
c=con.cursor()
defects=[
 ("INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid) VALUES ('bad_nullfrp',27.1,31.0,320,'2026-11-20 10:00+00','n',NULL,'D','27.1_31.0')"),
 ("INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid) VALUES ('bad_conf',27.1,31.0,320,'2026-11-20 10:01+00','x',3,'D','27.1_31.0')"),
 ("INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid) VALUES ('bad_bbox',40.0,31.0,320,'2026-11-20 10:02+00','n',3,'D','40.0_31.0')"),
 ("INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid) VALUES ('bad_grid',27.1,31.0,320,'2026-11-20 10:03+00','n',3,'D','99.9_99.9')"),
 ("INSERT INTO fire_alerts(alert_id,alert_type,severity,event_id,region_grid,alert_message) VALUES ('orphan','HIGH_FRP_HIGH_CONFIDENCE','HIGH','nonexistent','27.1_31.0','x')"),
]
for s in defects: c.execute(s)
dq=df("select check_name,failing_rows,status from analytics.v_data_quality").set_index('check_name')
want=['frp is NULL','confidence not in (l,n,h)','outside Egypt bbox (lat 21.5-32, lon 24.5-37)','region_grid inconsistent with lat/lon','event alert without matching detection']
got={w:int(dq.loc[w,'failing_rows']) for w in want}
rec("T09","DQ checks catch injected defects","Each check fires on a known bad row","5 bad rows inserted","each >=1",got,all(v>=1 for v in got.values()))
# T10 DQ undetected-by-metrics check
nm=int(dq.loc['detection with no regional_metrics window','failing_rows'])
rec("T10","Detections lacking metrics window are reported","Reconciliation check 12 sees the 4 injected detections","4 injected rows without metrics",">=4",nm,nm>=4)
# T11 health: freshness status with old ingest
hh=df("select indicator,value,status from analytics.v_pipeline_health order by ord")
c.execute("UPDATE fire_detections SET ingested_at=now()-interval '30 hours'")
st=q("select status from analytics.v_pipeline_health where ord=5")[0][0]
c.execute("UPDATE fire_detections SET ingested_at=now()-interval '8 hours'")
st2=q("select status from analytics.v_pipeline_health where ord=5")[0][0]
c.execute("UPDATE fire_detections SET ingested_at=now()-interval '10 minutes'")
st3=q("select status from analytics.v_pipeline_health where ord=5")[0][0]
rec("T11","Staleness thresholds (30h / 8h / 10min)","Monitoring status changes with data age","ingested_at shifted","CRITICAL / WARNING / OK",f"{st} / {st2} / {st3}",(st,st2,st3)==('CRITICAL','WARNING','OK'))
# cleanup defects
c.execute("DELETE FROM fire_detections WHERE event_id like 'bad_%'"); c.execute("DELETE FROM fire_alerts WHERE alert_id='orphan'")
# T12 REFRESH: new rows flow into views
before=df("select * from analytics.v_kpi_summary").iloc[0]
beforeg=int(df("select count(*) c from analytics.v_hotspot_grid").c[0])
new=[fixture.mk(26.0,33.0,dt.datetime(2026,12,1,11,5,tzinfo=dt.timezone.utc),55.0,'h',t4=367.0) ,fixture.mk(26.01,33.01,dt.datetime(2026,12,1,11,6,tzinfo=dt.timezone.utc),12.0,'h')]
print("load new",fixture.load(new))
after=df("select * from analytics.v_kpi_summary").iloc[0]
afterg=int(df("select count(*) c from analytics.v_hotspot_grid").c[0])
ok=(int(after.total_detections)==int(before.total_detections)+2 and float(after.max_frp_mw)==55.0 and float(after.max_bright_ti4_k)==367.0 and afterg==beforeg+1)
rec("T12","Refresh: 2 new detections propagate to KPI + grid views","View updates and KPI recalculation after source change","+2 rows (55 MW / 367 K) in new cell",f"total {int(before.total_detections)}->{int(before.total_detections)+2}, max FRP 55, max TI4 367, grids {beforeg}->{beforeg+1}",f"total {int(before.total_detections)}->{int(after.total_detections)}, max FRP {after.max_frp_mw}, TI4 {after.max_bright_ti4_k}, grids {beforeg}->{afterg}",ok)
newal=q("select severity,alert_type from analytics.v_alerts where event_id in (select event_id from fire_detections where frp=55)")
rec("T13","Refresh: new critical alert visible","Alert view reflects new alert","55 MW high-confidence","CRITICAL HIGH_FRP...",newal,newal==[('CRITICAL','HIGH_FRP_HIGH_CONFIDENCE')])
# T14 idempotency
n0=q("select count(*) from fire_detections")[0][0]; fixture.load(new); n1=q("select count(*) from fire_detections")[0][0]
rec("T14","Reload same data is idempotent","Upsert-by-event_id behaviour does not double count","re-send 2 rows",f"{n0}",f"{n1}",n0==n1)
# T15 hotspot level for new cell
lv=q("select hotspot_level,detections_7d from analytics.v_hotspot_grid where region_grid='26.0_33.0'")
rec("T15","Hotspot level rule (>=30 MW => Critical)","Thresholds applied as documented","cell 26.0_33.0 max FRP 55","Critical",lv,lv and lv[0][0]=='Critical')
# T16 queries Q01..Q14 all execute
import re
sql=open('/home/claude/out/analytics.sql').read().split('-- PART B')[-1]
qs=re.split(r'\n(?=-- Q\d\d)',sql)[1:]
okc=0; errs=[]
for s in qs:
    try: c.execute(s.split('\n',1)[1] if False else s); c.fetchall(); okc+=1
    except Exception as e: errs.append((s[:6],str(e)[:80]))
rec("T16","All 14 stand-alone KPI queries execute","Queries valid on schema",f"{len(qs)} queries",14,okc,okc==14 and len(qs)==14,str(errs))
# T17 filter behaviour (slicer equivalent): date filter on fact view equals pandas
sl=q("select count(*), round(avg(frp)::numeric,2) from analytics.v_fire_detections where event_date between '2026-11-15' and '2026-11-20' and confidence_label='High'")[0]
raw=df("select * from fire_detections"); raw['d']=pd.to_datetime(raw.event_timestamp,utc=True).dt.date
p=raw[(raw.d>=dt.date(2026,11,15))&(raw.d<=dt.date(2026,11,20))&(raw.confidence=='h')]
rec("T17","Slicer-equivalent filter (date range + High confidence)","Filtered SQL matches pandas","15-20 Nov, High",(len(p),round(p.frp.mean(),2)),sl,(len(p),float(round(p.frp.mean(),2)))==(sl[0],float(sl[1])))
json.dump(R,open('/home/claude/out/test_results.json','w'),indent=1)
for r in R: print(r['id'],r['status'],r['name'],'|',r['actual'][:110],'|',r['issue'])
