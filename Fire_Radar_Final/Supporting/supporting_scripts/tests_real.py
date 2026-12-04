"""Test suite on the REAL warehouse dump (246 NASA FIRMS VIIRS NOAA-20 detections, 2026-11-28..12-02).
Read-only tests run on DB fire_real. Mutation tests (injected defects, refresh) run on a CLONE (fire_real_clone)."""
import json, re, os, datetime as dt, pandas as pd, psycopg2, warnings, subprocess
warnings.filterwarnings("ignore")
H="host=/tmp port=5433 user=fire_user"
def conn(db): c=psycopg2.connect(f"{H} dbname={db}"); c.autocommit=True; return c
con=conn("fire_real")
def q(sql,c=None):
    cur=(c or con).cursor(); cur.execute(sql); return cur.fetchall()
def df(sql,c=None): return pd.read_sql(sql,c or con)
R=[]
def rec(id,name,obj,inp,exp,act,ok,issue=""):
    R.append(dict(id=id,name=name,objective=obj,input=inp,expected=str(exp),actual=str(act),status="PASS" if ok else "FAIL",issue=issue))
raw=df("select * from fire_detections"); raw['ts']=pd.to_datetime(raw.event_timestamp,utc=True)
met=df("select * from regional_metrics"); al=df("select * from fire_alerts")
# R01
n=q("select count(*) from information_schema.views where table_schema='analytics'")[0][0]
rec("R01","analytics.sql deploys on real warehouse","12 views created without error","analytics.sql on dump",12,n,n==12)
# R02 loaded counts
cnt=q("select (select count(*) from fire_detections),(select count(*) from regional_metrics),(select count(*) from fire_alerts)")[0]
rec("R02","Dump restored completely","Row counts equal those seen in the source DB (246 detections confirmed by SELECT count(*) on the user's DB)","dump",(246,158,5),cnt,cnt==(246,158,5))
# R03 KPI vs pandas
k=df("select * from analytics.v_kpi_summary").iloc[0]; anc=raw.ts.max()
exp=dict(total=len(raw),h24=int((raw.ts>anc-pd.Timedelta(hours=24)).sum()),d7=int((raw.ts>anc-pd.Timedelta(days=7)).sum()),avg=round(raw.frp.mean(),2),mx=raw.frp.max(),tot=round(raw.frp.sum(),1),t4=raw.bright_ti4.max(),ph=round(100*(raw.confidence=='h').mean(),1),pn=round(100*(raw.daynight=='N').mean(),1),grids=raw.region_grid.nunique())
act=dict(total=int(k.total_detections),h24=int(k.detections_last_24h),d7=int(k.detections_last_7d),avg=float(k.avg_frp_mw),mx=float(k.max_frp_mw),tot=float(k.total_frp_mw),t4=float(k.max_bright_ti4_k),ph=float(k.pct_high_confidence),pn=float(k.pct_night),grids=int(k.active_grid_cells))
rec("R03","KPI summary equals independent pandas calculation","KPI correctness on real data","v_kpi_summary vs pandas",exp,act,all(abs(float(exp[x])-float(act[x]))<0.011 for x in exp))
# R04 daily trend
d=df("select * from analytics.v_daily_trend order by event_date")
pd_daily=raw.groupby(raw.ts.dt.date).size()
ok=list(d.detections)==list(pd_daily.values) and int(d.detections.sum())==246
rec("R04","Daily trend equals pandas groupby","Per-day counts and total","5 days",list(pd_daily.values),list(d.detections),ok)
# R05 hotspot grid
h=df("select * from analytics.v_hotspot_grid").set_index('region_grid').sort_index()
g=raw.groupby('region_grid').agg(n=('event_id','count'),lat=('latitude','mean'),lon=('longitude','mean'),fr=('frp','sum')).sort_index()
ok=(h.detections_all==g.n).all() and ((h.centroid_lat-g.lat).abs().max()<1e-9) and ((h.centroid_lon-g.lon).abs().max()<1e-9) and ((h.total_frp_mw-g.fr).abs().max()<=0.0501)
rec("R05","Hotspot grid = pandas (counts, centroids, FRP)","Map layer uses real coordinates only; total FRP equals exact sum within 0.05 (view rounds to 1 decimal)",f"{len(h)} cells","counts identical, centroids identical, FRP within 0.05",f"cells={len(h)}, max centroid diff {max((h.centroid_lat-g.lat).abs().max(),(h.centroid_lon-g.lon).abs().max()):.1e}",ok and len(h)==84,"First run FAILED: test compared to Python's round-half-even; PostgreSQL rounds half-up (e.g. 1.05 -> 1.1). Test criterion corrected, SQL unchanged.")
# R06 hotspot level rule recomputed in pandas
def lvl(r):
    n7=r.n; m=r.mx
    return 'Critical' if n7>=10 or m>=30 else 'High' if n7>=5 or m>=10 else 'Moderate' if n7>=2 else 'Low'
g2=raw.groupby('region_grid').agg(n=('event_id','count'),mx=('frp','max')).sort_index(); g2['lvl']=g2.apply(lvl,axis=1)
ok=(h.hotspot_level==g2.lvl).all()
rec("R06","Hotspot level rule matches independent implementation","Documented thresholds applied correctly","84 cells",g2.lvl.value_counts().to_dict(),h.hotspot_level.value_counts().to_dict(),ok)
# R07 DQ independent recompute
rg=(raw.latitude.round(1).map(lambda v:f"{v:.1f}")+"_"+raw.longitude.round(1).map(lambda v:f"{v:.1f}"))
mism=int((rg!=raw.region_grid).sum())
mm=met.copy(); mm['ws']=pd.to_datetime(mm.window_start,utc=True); raw['w']=raw.ts.dt.floor('h')
cc=raw.groupby(['w','region_grid']).size().rename('c').reset_index()
chk=mm.merge(cc,left_on=['ws','region_grid'],right_on=['w','region_grid'],how='outer')
bad=int(((chk.fire_count!=chk.c)|chk.fire_count.isna()|chk.c.isna()).sum())
dq=df("select * from analytics.v_data_quality"); sq=int((dq.failing_rows>0).sum())
rec("R07","Data-quality view agrees with independent pandas checks","DQ result trustworthy; real data is clean on all 12 checks","pandas: grid mismatches / metric mismatches","0 / 0 / 0 failed checks",f"{mism} / {bad} / {sq} failed checks",mism==0 and bad==0 and sq==0)
# R08 alerts: recompute Spark alert rules
ev=raw[(raw.confidence=='h')&(raw.frp>10)]
cl=met[(met.fire_count>=5)|(met.avg_frp>=15)]
exp_ids=set("event_"+ev.event_id)|{f"cluster_{r.region_grid}_{pd.Timestamp(r.window_start).tz_convert('UTC'):%Y%m%d%H%M}" for r in cl.itertuples()}
rec("R08","Stored alerts equal alerts recomputed from the documented rules","Verifies existing Spark alert logic output on real data","rules: h&FRP>10 ; cluster count>=5 or avg FRP>=15",sorted(exp_ids),sorted(al.alert_id),exp_ids==set(al.alert_id))
# R09 alert map coords
va=df("select * from analytics.v_alerts")
ok=va.map_lat.notna().all() and (va[va.alert_type=='CLUSTER_SPIKE'].map_source=='grid centre').all() and len(va)==5
rec("R09","Alert view gives every alert a map position","Cluster alerts (NULL lat/lon in source) get grid centre","5 alerts","0 null positions",int(va.map_lat.isna().sum()),ok)
# R10 anomaly behaviour on 5 days
an=df("select * from analytics.v_anomaly_daily order by event_date")
rec("R10","Anomaly view: insufficient baseline + partial day honestly labelled","No false SPIKE/DROP with <6 days","5 real days","4x INSUFFICIENT_BASELINE + 1x PARTIAL_DAY",list(an.anomaly_flag),list(an.anomaly_flag)==['INSUFFICIENT_BASELINE']*4+['PARTIAL_DAY'])
# R11 other views sanity
hp=df("select * from analytics.v_hourly_pattern"); rc=df("select * from analytics.v_region_change"); ad=df("select * from analytics.v_alert_daily"); ih=df("select * from analytics.v_ingest_hourly")
ok=int(hp.detections.sum())==246 and int(ad.alerts.sum())==5 and set(rc.trend)<= {'NEW'} and int(rc.last_7d.sum())==246
rec("R11","Hourly pattern / region change / alert daily / ingest hourly reconcile","Sums equal source totals",f"hourly={int(hp.detections.sum())}, alerts={int(ad.alerts.sum())}",f"246 / 5 / all cells NEW (no previous week)",f"{int(hp.detections.sum())} / {int(ad.alerts.sum())} / {set(rc.trend)}",ok)
# R12 Q01..Q14
sql=open('/home/claude/out/analytics.sql').read().split('-- PART B')[-1]
qs=re.split(r'\n(?=-- Q\d\d)',sql)[1:]; okc=0; errs=[]
for s in qs:
    try: cur=con.cursor(); cur.execute(s); cur.fetchall(); okc+=1
    except Exception as e: errs.append(str(e)[:80])
rec("R12","All 14 KPI queries execute on real data","Queries valid",f"{len(qs)} queries",14,okc,okc==14,str(errs))
# R13 slicer-equivalent filter
sl=q("select count(*),round(avg(frp)::numeric,2) from analytics.v_fire_detections where event_date between '2026-11-29' and '2026-12-01' and day_night='Night'")[0]
p=raw[(raw.ts.dt.date>=dt.date(2026,11,29))&(raw.ts.dt.date<=dt.date(2026,12,1))&(raw.daynight=='N')]
rec("R13","Slicer-equivalent filter (date range + Night) equals pandas","Filter behaviour that Power BI slicers will reproduce","29 Nov-1 Dec, Night",(len(p),float(round(p.frp.mean(),2))),(sl[0],float(sl[1])),(len(p),float(round(p.frp.mean(),2)))==(sl[0],float(sl[1])))
# ---------- mutation tests on a CLONE ----------
con.close()
adm=psycopg2.connect(f"host=/tmp port=5433 user=postgres dbname=postgres"); adm.autocommit=True
c=adm.cursor(); c.execute("DROP DATABASE IF EXISTS fire_real_clone"); c.execute("CREATE DATABASE fire_real_clone TEMPLATE fire_real OWNER fire_user"); adm.close()
cl_=conn("fire_real_clone")
subprocess.run(f"psql -h /tmp -p 5433 -U fire_user -d fire_real_clone -q -f /home/claude/out/analytics.sql >/dev/null 2>&1",shell=True)
# R14 defects injected
for s in ["INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid) VALUES ('bad1',27.1,31.0,320,'2026-12-02 10:00+00','n',NULL,'D','27.1_31.0')",
 "INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid) VALUES ('bad2',40.0,31.0,320,'2026-12-02 10:01+00','x',3,'D','40.0_31.0')",
 "INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid) VALUES ('bad3',27.1,31.0,320,'2026-12-02 10:02+00','n',3,'D','9.9_9.9')",
 "INSERT INTO fire_alerts(alert_id,alert_type,severity,event_id,region_grid,alert_message) VALUES ('orph','HIGH_FRP_HIGH_CONFIDENCE','HIGH','nope','27.1_31.0','x')"]:
    q_=cl_.cursor(); q_.execute(s)
dq2=df("select check_name,failing_rows from analytics.v_data_quality",cl_).set_index('check_name').failing_rows
want={'frp is NULL':1,'confidence not in (l,n,h)':1,'outside Egypt bbox (lat 21.5-32, lon 24.5-37)':1,'region_grid inconsistent with lat/lon':1,'event alert without matching detection':1}
got={k_:int(dq2[k_]) for k_ in want}
rec("R14","DQ checks catch defects injected into a clone of the real data","Each rule fires on a known bad row","4 bad detections + 1 orphan alert (clone DB)",want,got,got==want)
q_=cl_.cursor(); q_.execute("DELETE FROM fire_detections WHERE event_id like 'bad%'"); q_.execute("DELETE FROM fire_alerts WHERE alert_id='orph'")
# R15 staleness thresholds
def st(sec): q_.execute(f"UPDATE fire_detections SET ingested_at=now()-interval '{sec}'"); return q("select status from analytics.v_pipeline_health where ord=5",cl_)[0][0]
r=(st('30 hours'),st('8 hours'),st('10 minutes'))
rec("R15","Staleness thresholds (30h / 8h / 10min)","Monitoring status reacts to data age","ingested_at shifted on clone","CRITICAL / WARNING / OK",' / '.join(r),r==('CRITICAL','WARNING','OK'))
# R16 refresh
b=df("select * from analytics.v_kpi_summary",cl_).iloc[0]; bg=q("select count(*) from analytics.v_hotspot_grid",cl_)[0][0]; ba=q("select count(*) from analytics.v_alerts",cl_)[0][0]
q_.execute("INSERT INTO fire_detections(event_id,latitude,longitude,bright_ti4,event_timestamp,confidence,frp,daynight,region_grid,satellite,instrument) VALUES ('t_new1',26.0,33.0,380,'2026-12-02 12:30+00','h',55,'D','26.0_33.0','N20','VIIRS'),('t_new2',26.01,33.01,330,'2026-12-02 12:31+00','n',3,'D','26.0_33.0','N20','VIIRS')")
q_.execute("INSERT INTO fire_alerts(alert_id,alert_type,severity,event_id,region_grid,latitude,longitude,event_timestamp,fire_count,frp,bright_ti4,confidence,alert_message) VALUES ('event_t_new1','HIGH_FRP_HIGH_CONFIDENCE','CRITICAL','t_new1','26.0_33.0',26.0,33.0,'2026-12-02 12:30+00',1,55,380,'h','test')")
a=df("select * from analytics.v_kpi_summary",cl_).iloc[0]; ag=q("select count(*) from analytics.v_hotspot_grid",cl_)[0][0]; aa=q("select count(*) from analytics.v_alerts",cl_)[0][0]
lv=q("select hotspot_level from analytics.v_hotspot_grid where region_grid='26.0_33.0'",cl_)[0][0]
ok=(int(a.total_detections)==248 and float(a.max_frp_mw)==55 and float(a.max_bright_ti4_k)==380 and ag==bg+1 and aa==ba+1 and int(a.critical_alerts)==1 and lv=='Critical')
rec("R16","Refresh: new detections + alert reach KPI, grid, alert views","SQL view updates and KPI recalculation after source change (clone DB)","+2 detections (55 MW) and 1 critical alert",f"total 246->248, max FRP 55, TI4 380, cells {bg}->{bg+1}, alerts {ba}->{ba+1}, critical 1, cell level Critical",f"total {int(b.total_detections)}->{int(a.total_detections)}, max FRP {a.max_frp_mw}, TI4 {a.max_bright_ti4_k}, cells {bg}->{ag}, alerts {ba}->{aa}, critical {int(a.critical_alerts)}, level {lv}",ok)
# R17 idempotent upsert-like
q_.execute("INSERT INTO fire_detections(event_id,latitude,longitude,event_timestamp,region_grid) VALUES ('t_new1',26.0,33.0,'2026-12-02 12:30+00','26.0_33.0') ON CONFLICT (event_id) DO NOTHING")
n2=q("select count(*) from fire_detections",cl_)[0][0]
rec("R17","Re-sending an existing event does not duplicate it","Primary-key upsert keeps KPIs stable","event t_new1 re-sent",248,n2,n2==248)
cl_.close()
adm=psycopg2.connect(f"host=/tmp port=5433 user=postgres dbname=postgres"); adm.autocommit=True; adm.cursor().execute("DROP DATABASE fire_real_clone"); adm.close()
json.dump(R,open('/home/claude/out/test_results_real.json','w'),indent=1)
for r in R: print(r['id'],r['status'],r['name'],'|',r['actual'][:100],'|',r['issue'])
