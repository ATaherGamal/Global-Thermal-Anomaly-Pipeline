import pandas as pd, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt, sys
D=sys.argv[1]; O=sys.argv[2]
det=pd.read_csv(D+'/v_fire_detections.csv'); hot=pd.read_csv(D+'/v_hotspot_grid.csv'); day=pd.read_csv(D+'/v_daily_trend.csv')
col={'Critical':'#B71C1C','High':'#E65100','Moderate':'#F9A825','Low':'#9E9E9E'}
plt.rcParams.update({'axes.spines.top':False,'axes.spines.right':False})
fig,ax=plt.subplots(figsize=(7.4,7),dpi=150)
ax.scatter(det.longitude,det.latitude,s=1.5,c='#37474F',alpha=.25,zorder=2,label=f'Detections ({len(det):,})')
for lv in ['Critical']:
    h=hot[hot.hotspot_level==lv]; ax.scatter(h.centroid_lon,h.centroid_lat,s=4+h.detections_all*.5,c=col[lv],alpha=.55,ec='none',label=f'Critical cells ({len(h):,})',zorder=3)
t=hot.sort_values('total_frp_mw',ascending=False).head(3)
for r in t.itertuples(): ax.annotate(f"{r.region_grid} ({r.detections_all} det., {r.total_frp_mw:,.0f} MW)",(r.centroid_lon,r.centroid_lat),xytext=(10,10),textcoords='offset points',fontsize=7)
ax.set_xlim(-19,53); ax.set_ylim(-36,39); ax.set_aspect(1); ax.set_xlabel('Longitude (E)'); ax.set_ylabel('Latitude (N)'); ax.grid(alpha=.2)
ax.set_title('Thermal detections 5-9 Dec 2026 (VIIRS NOAA-20); no basemap in this figure',fontsize=9,loc='left'); ax.legend(fontsize=8,loc='lower left',frameon=False)
fig.tight_layout(); fig.savefig(O+'/map.png'); plt.close()
fig,ax=plt.subplots(figsize=(7,3.2),dpi=150); n=len(day)
ax.bar(day.event_date,day.detections,color=['#E65100']*(n-1)+['#FFCCBC'],ec=['none']*(n-1)+['#E65100'],hatch=['']*(n-1)+['//'])
for i,v in enumerate(day.detections): ax.text(i,v+500,f'{v:,}',ha='center',fontsize=8)
ax.set_ylabel('Detections'); ax.set_title('Daily detections (hatched = 9 Dec, partial: data ends 14:05 UTC)',fontsize=9,loc='left'); fig.tight_layout(); fig.savefig(O+'/daily.png'); plt.close()
fig,ax=plt.subplots(figsize=(7,3.2),dpi=150); g=det.groupby('event_hour_utc').size().reindex(range(24),fill_value=0)
ax.bar(g.index,g.values,color=['#E65100' if v else '#ECEFF1' for v in g.values]); ax.set_xlabel('Hour of day (UTC)'); ax.set_ylabel('Detections'); ax.set_xticks(range(0,24,2))
ax.set_title('Detections by hour (UTC)',fontsize=9,loc='left'); fig.tight_layout(); fig.savefig(O+'/hourly.png'); plt.close()
