import pandas as pd, matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt
D='/home/claude/new2/'; O='/home/claude/figs/'
det=pd.read_csv(D+'v_fire_detections.csv'); hot=pd.read_csv(D+'v_hotspot_grid.csv'); day=pd.read_csv(D+'v_daily_trend.csv'); hp=pd.read_csv(D+'v_hourly_pattern.csv')
col={'Critical':'#B71C1C','High':'#E65100','Moderate':'#F9A825','Low':'#9E9E9E'}
plt.rcParams.update({'font.family':'DejaVu Sans','axes.spines.top':False,'axes.spines.right':False})
# map
fig,ax=plt.subplots(figsize=(8,6.4),dpi=170)
ax.add_patch(plt.Rectangle((24.5,21.5),12.5,10.5,fill=False,ec='#90A4AE',ls='--',lw=1))
ax.scatter(det.longitude,det.latitude,s=6,c='#37474F',alpha=.45,label=f'Individual detections ({len(det)})',zorder=2)
for lv in ['Low','Moderate','High','Critical']:
    h=hot[hot.hotspot_level==lv]; ax.scatter(h.centroid_lon,h.centroid_lat,s=h.detections_7d*22,c=col[lv],alpha=.8 if lv in('High','Critical') else .5,ec='white',lw=.6,label=f'{lv} cell ({len(h)})',zorder=3)
for r in hot.sort_values('detections_all',ascending=False).head(3).itertuples():
    ax.annotate(f"{r.region_grid}\n{r.detections_all} det., max {r.max_frp_all:.1f} MW",(r.centroid_lon,r.centroid_lat),xytext=(8,8),textcoords='offset points',fontsize=7.5,color='#263238')
ax.set_xlim(24,37.5); ax.set_ylim(21,32.5); ax.set_aspect(1.0); ax.set_xlabel('Longitude (E)'); ax.set_ylabel('Latitude (N)')
ax.set_title('Thermal hotspots, 28 Nov - 3 Dec 2026 (VIIRS NOAA-20, real warehouse data)\nbubble size = detections per 0.1° cell; dashed box = FIRMS query area; no basemap in this figure',fontsize=9,loc='left')
ax.legend(fontsize=7.5,loc='lower left',frameon=False); ax.grid(alpha=.2)
fig.tight_layout(); fig.savefig(O+'map.png'); plt.close()
# daily
fig,ax=plt.subplots(figsize=(7,3.2),dpi=170)
n=len(day); c=['#E65100']*(n-1)+['#FFCCBC']; ax.bar(day.event_date,day.detections,color=c,ec=['none']*(n-1)+['#E65100'],hatch=['']*(n-1)+['//'])
for i,v in enumerate(day.detections): ax.text(i,v+1.5,str(v),ha='center',fontsize=8)
ax.tick_params(axis='x',labelsize=7); ax.set_ylabel('Detections'); ax.set_title('Daily detections (hatched = 3 Dec, partial day: data ends 10:55 UTC)',fontsize=9,loc='left'); fig.tight_layout(); fig.savefig(O+'daily.png'); plt.close()
# hourly
fig,ax=plt.subplots(figsize=(7,3.2),dpi=170)
g=hp.groupby('event_hour_utc').detections.sum().reindex(range(24),fill_value=0)
ax.bar(g.index,g.values,color=['#E65100' if v else '#ECEFF1' for v in g.values]); ax.set_xlabel('Hour of day (UTC)'); ax.set_ylabel('Detections'); ax.set_xticks(range(0,24,2))
ax.set_title('Detections by hour (UTC): clustered at satellite overpass times',fontsize=9,loc='left'); fig.tight_layout(); fig.savefig(O+'hourly.png'); plt.close()
