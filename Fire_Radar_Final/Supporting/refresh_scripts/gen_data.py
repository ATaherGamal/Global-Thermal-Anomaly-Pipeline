import csv,json,sys
def conv(v):
    if v=='' or v is None: return None
    try:
        f=float(v)
        if f!=f or f in (float('inf'),float('-inf')): return v   # e.g. an event_id like 43254641699e4725
        return int(f) if f==int(f) and '.' not in v and 'e' not in v.lower() else f
    except ValueError: return v
def rows(S,name,cols=None):
    out=[]
    for r in csv.DictReader(open(f'{S}/{name}.csv',encoding='utf-8')):
        r={k:conv(v) for k,v in r.items()}
        out.append({k:r[k] for k in cols} if cols else r)
    return out
def build(S):
    kpi=rows(S,'v_kpi_summary')[0]
    d={'kpi':kpi,
     'daily':rows(S,'v_daily_trend',['event_date','detections','avg_frp','total_frp','max_frp','max_bright_ti4','high_conf_detections','active_grids','detections_ma7','detections_dod_change','is_latest_day']),
     'hourly':rows(S,'v_hourly_pattern',['event_hour_utc','event_hour_cairo','day_night','detections','avg_frp','max_frp']),
     'hot':rows(S,'v_hotspot_grid',['region_grid','centroid_lat','centroid_lon','detections_all','total_frp_mw','max_frp_all','hotspot_level','alerts_all_time','days_active']),
     'alerts':[{k:r[k] for k in ['alert_type','severity','region_grid','alert_date','frp','alert_message','map_lat','map_lon']}
               for r in sorted(rows(S,'v_alerts'),key=lambda r:str(r.get('event_timestamp') or r.get('window_end') or r.get('created_at') or ''),reverse=True)],  # newest first
     'pts':[[round(float(r['longitude']),3),round(float(r['latitude']),3),conv(r['frp']),r['day_night'],r['frp_class'],r['event_date'],conv(r['event_hour_cairo'])] for r in csv.DictReader(open(f'{S}/v_fire_detections.csv',encoding='utf-8'))],
     'health':[{**r,'value':str(r['value']) if r['value'] is not None else None} for r in rows(S,'v_pipeline_health',['ord','category','indicator','value','status','ts'])],
     'dq':rows(S,'v_data_quality',['ord','table_name','check_name','failing_rows','total_rows','failing_pct','status']),
     'anom':rows(S,'v_anomaly_daily',['event_date','detections','total_frp','baseline_mean','baseline_std','base_days','z_detections','z_total_frp','anomaly_flag']),
     'region':rows(S,'v_region_change',['region_grid','last_7d','prev_7d','change_abs','change_pct','trend'])}
    return d
if __name__=='__main__':
    json.dump(build(sys.argv[1]),open(sys.argv[2],'w'))
