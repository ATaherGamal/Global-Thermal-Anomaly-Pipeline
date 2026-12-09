import csv,re,sys,xlsxwriter
src,out=sys.argv[1],sys.argv[2]
views=['v_alert_daily','v_alerts','v_anomaly_daily','v_daily_trend','v_data_quality','v_fire_detections','v_hotspot_grid','v_hourly_pattern','v_ingest_hourly','v_kpi_summary','v_pipeline_health','v_region_change']
STR={'event_id','alert_id','region_grid','event_date','alert_date','day_night','confidence','confidence_label'}
num=re.compile(r'^-?\d+(\.\d+)?$')
wb=xlsxwriter.Workbook(out,{'constant_memory':True})
for v in views:
    ws=wb.add_worksheet(v)
    with open(f'{src}/{v}.csv',newline='',encoding='utf8') as f:
        r=csv.reader(f); hdr=next(r); ws.write_row(0,0,hdr)
        for i,row in enumerate(r,1):
            for j,val in enumerate(row):
                if val=='': continue
                if hdr[j] not in STR and num.match(val) and not (len(val)>1 and val[0]=='0' and val[1].isdigit()):
                    ws.write_number(i,j,float(val) if '.' in val else int(val))
                else: ws.write_string(i,j,val)
wb.close()
