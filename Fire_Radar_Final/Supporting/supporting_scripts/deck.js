const pptxgen = require('pptxgenjs');
const pres = new pptxgen(); pres.layout='LAYOUT_WIDE'; // 13.33 x 7.5
pres.title='NASA FIRMS Fire Radar - Analytics & Dashboard';
const DK='1F2A30', OR='E65100', LT='FFF8F2', GR='546E7A', RD='B71C1C', GN='2E7D32', AM='F9A825';
const F='Segoe UI';
function title(s,t,sub){ s.background={color:LT}; s.addText(t,{x:.6,y:.35,w:12.1,h:.8,fontFace:F,fontSize:30,bold:true,color:DK,isTextBox:true,margin:0}); if(sub) s.addText(sub,{x:.6,y:1.1,w:12.1,h:.4,fontFace:F,fontSize:14,color:GR,isTextBox:true,margin:0});}
function card(s,x,y,w,h,head,body,col){ s.addShape(pres.shapes.ROUNDED_RECTANGLE,{x,y,w,h,fill:{color:'FFFFFF'},line:{color:'E0D5CC',width:1},rectRadius:.1,objectName:'card'});
  s.addShape(pres.shapes.OVAL,{x:x+.2,y:y+.2,w:.42,h:.42,fill:{color:col||OR},line:{color:col||OR},objectName:'dot'});
  s.addText(head,{x:x+.75,y:y+.15,w:w-.9,h:.5,fontFace:F,fontSize:15,bold:true,color:DK,isTextBox:true,margin:0,valign:'middle'});
  s.addText(body,{x:x+.25,y:y+.8,w:w-.5,h:h-.95,fontFace:F,fontSize:12.5,color:'37474F',isTextBox:true,margin:0,valign:'top'});}
// 1 title
let s=pres.addSlide(); s.background={color:DK};
s.addShape(pres.shapes.OVAL,{x:9.6,y:1.2,w:3.6,h:3.6,fill:{color:OR},line:{color:OR},objectName:'motif'});
s.addShape(pres.shapes.OVAL,{x:10.35,y:1.95,w:2.1,h:2.1,fill:{color:'FF8F00'},line:{color:'FF8F00'},objectName:'motif2'});
s.addText('NASA FIRMS Fire Radar',{x:.7,y:2.0,w:8.5,h:1,fontFace:F,fontSize:44,bold:true,color:'FFFFFF',isTextBox:true,margin:0});
s.addText('Analytics layer, SQL views and Power BI dashboard for Egypt thermal detections',{x:.7,y:3.1,w:8.5,h:1,fontFace:F,fontSize:20,color:'FFCCBC',isTextBox:true,margin:0});
s.addText('Data Analytics & BI deliverable',{x:.7,y:5.8,w:8,h:.4,fontFace:F,fontSize:14,color:'B0BEC5',isTextBox:true,margin:0});
s.addNotes('Overview of the analytics work built on the existing Kafka/Spark/PostgreSQL pipeline.');
// 2 exec summary / status
s=pres.addSlide(); title(s,'What was delivered - and what remains','Honest status at hand-over');
card(s,.6,1.8,3.9,2.3,'Delivered & executed','analytics.sql: 12 dashboard views + 14 KPI queries, run on PostgreSQL 16 with the project\'s exact schema. 35/35 executed tests passed (17 on real data, 18 on a synthetic fixture).',GN);
card(s,4.7,1.8,3.9,2.3,'Delivered: Power BI report','PowerBI_Dashboard.pbix: 6 pages, real map, monitoring page, slicers on Data Detail. Tested in the Power BI Service (7 tests). The build kit (Power Query, model, DAX, theme, specification) is also included.',AM);
card(s,8.8,1.8,3.9,2.3,'Limits','Opened and saved in Power BI Desktop; six DAX measures embedded and used by five cards. Real data covers only 6 days (28 Nov - 3 Dec); the .pbix holds the 3 Dec data. The Hotspots map was upgraded from Bing Maps to Azure Maps.',RD);
s.addText('Real data: 304 VIIRS detections (28 Nov - 3 Dec 2026, refreshed 4 Dec) from the team local pipeline, restored into a scratch database. A labelled synthetic fixture covers what 5 days cannot (anomalies, staleness).',{x:.6,y:4.5,w:12.1,h:1.2,fontFace:F,fontSize:15,color:DK,isTextBox:true,margin:0});
s.addNotes('Numbers are thermal detections, not confirmed fires.');
// 3 architecture
s=pres.addSlide(); title(s,'Data architecture','Existing pipeline untouched; analytics is a read-only layer');
const boxes=[['NASA FIRMS API','VIIRS, Egypt bbox',GR],['Airflow + producer','hourly, dedupe by event_id',GR],['Kafka','topic nasa-fires',GR],['Spark Streaming','clean, 1h windows, alerts',GR],['PostgreSQL','fire_detections, regional_metrics, fire_alerts',DK]];
boxes.forEach((b,i)=>{const x=.5+i*2.5; s.addShape(pres.shapes.ROUNDED_RECTANGLE,{x,y:1.9,w:2.2,h:1.3,fill:{color:b[2]},line:{color:b[2]},rectRadius:.08,objectName:'node'});
 s.addText([{text:b[0],options:{bold:true,fontSize:13,breakLine:true}},{text:b[1],options:{fontSize:10.5}}],{x:x+.05,y:1.95,w:2.1,h:1.2,fontFace:F,color:'FFFFFF',align:'center',valign:'middle',isTextBox:true,margin:2});
 if(i<4) s.addText('→',{x:x+2.2,y:2.25,w:.3,h:.5,fontSize:20,color:OR,bold:true,align:'center',isTextBox:true,margin:0});});
s.addShape(pres.shapes.ROUNDED_RECTANGLE,{x:7.5,y:4.1,w:2.4,h:1.2,fill:{color:OR},line:{color:OR},rectRadius:.08,objectName:'node'});
s.addText([{text:'schema analytics',options:{bold:true,fontSize:13,breakLine:true}},{text:'12 views (this work)',options:{fontSize:10.5}}],{x:7.55,y:4.15,w:2.3,h:1.1,fontFace:F,color:'FFFFFF',align:'center',valign:'middle',isTextBox:true,margin:2});
s.addShape(pres.shapes.ROUNDED_RECTANGLE,{x:10.3,y:4.1,w:2.4,h:1.2,fill:{color:'0277BD'},line:{color:'0277BD'},rectRadius:.08,objectName:'node'});
s.addText([{text:'Power BI',options:{bold:true,fontSize:13,breakLine:true}},{text:'Import mode, 6 pages',options:{fontSize:10.5}}],{x:10.35,y:4.15,w:2.3,h:1.1,fontFace:F,color:'FFFFFF',align:'center',valign:'middle',isTextBox:true,margin:2});
s.addText('→',{x:9.9,y:4.45,w:.4,h:.5,fontSize:20,color:OR,bold:true,align:'center',isTextBox:true,margin:0});
s.addText('↓',{x:11.4,y:3.25,w:.6,h:.7,fontSize:22,color:OR,bold:true,align:'center',isTextBox:true,margin:0});
s.addText('PostgreSQL warehouse on localhost:5433 (db fire_warehouse). Dropping schema analytics removes this work with no effect on the pipeline.',{x:.6,y:4.2,w:6.6,h:1.2,fontFace:F,fontSize:13,color:DK,isTextBox:true,margin:0});
// 4 methodology
s=pres.addSlide(); title(s,'Analytics methodology','Every KPI traces to real columns; thresholds are documented');
card(s,.6,1.7,3.9,2.4,'Inspect first','Read schema, Spark rules and alert logic. Identified lat/lon, region_grid (0.1°), FRP, TI4, confidence, day/night.');
card(s,4.7,1.7,3.9,2.4,'Anchor on data time','Rolling 24h / 7d windows use the latest detection, not now(), so a delayed feed is not read as zero fires.');
card(s,8.8,1.7,3.9,2.4,'Document assumptions','Hotspot levels, anomaly z-score (±2) and staleness limits are analyst assumptions to calibrate on real data.');
s.addText('KPIs: total / 24h / 7d detections • week-over-week change • FRP avg/max/total • max TI4 • % high confidence • % night • active grid cells • alerts by severity • data quality • freshness',{x:.6,y:4.5,w:12.1,h:1,fontFace:F,fontSize:14,color:DK,isTextBox:true,margin:0});
// 5 SQL
s=pres.addSlide(); title(s,'SQL implementation','analytics.sql – idempotent, layered, validated on the real schema');
const rows=[['Layer','Views'],['Fact','v_fire_detections'],['KPI','v_kpi_summary'],['Trends','v_daily_trend, v_hourly_pattern, v_anomaly_daily'],['Geography','v_hotspot_grid, v_region_change'],['Alerts','v_alerts, v_alert_daily'],['Monitoring','v_data_quality, v_pipeline_health, v_ingest_hourly']];
s.addTable(rows.map((r,i)=>r.map(c=>({text:c,options:{bold:i==0,color:i==0?'FFFFFF':DK,fill:{color:i==0?DK:(i%2?'FFFFFF':'FBE9E0')},fontFace:F,fontSize:13}}))),{x:.6,y:1.8,w:7.4,colW:[1.9,5.5],border:{type:'solid',color:'E0D5CC',pt:1}});
s.addText([{text:'12',options:{fontSize:64,bold:true,color:OR,breakLine:true}},{text:'views created without error',options:{fontSize:14,color:DK,breakLine:true}},{text:'14',options:{fontSize:64,bold:true,color:OR,breakLine:true}},{text:'stand-alone KPI queries, all executed',options:{fontSize:14,color:DK}}],{x:8.8,y:1.6,w:4,h:4.6,fontFace:F,isTextBox:true,margin:0});
// 6 dashboard design
s=pres.addSlide(); title(s,'Dashboard design','Six pages as built, NASA theme, slicers on the Data Detail page');
const pg=[['1 Overview','Cards (max power, 24 h detections, avg power, critical alerts), daily trend, hotspot levels'],['2 Hotspots','Real map of Egypt with hotspot bubbles + cell table'],['3 Detections and Alerts','Hour-of-day, alert list, detections plot'],['4 Trends & Anomalies','Daily power, hour pattern, anomaly check, weekly change'],['5 Monitoring','Pipeline health, DQ checks, rows per hour'],['6 Data Detail','Detections table with 4 slicers and 4 cards']];
pg.forEach((p,i)=>{const x=.6+(i%3)*4.1, y=1.8+Math.floor(i/3)*2.1; card(s,x,y,3.9,1.9,p[0],p[1],i==1?RD:OR);});
s.addText('Slicers (Data Detail only): confidence, day/night, FRP class, grid cell.',{x:.6,y:6.1,w:12,h:.4,fontFace:F,fontSize:14,color:GR,isTextBox:true,margin:0});
// 7 map
s=pres.addSlide(); title(s,'Thermal hotspots map','Real coordinates only – nothing geocoded or invented');
card(s,.6,1.8,5.9,2.0,'Layer 1: grid hotspots','Bubble at the centroid of the real detections in each 0.1° cell (~11 km); size = 7-day count; colour = hotspot level.',RD);
card(s,6.8,1.8,5.9,2.0,'Layer 2: detection points','Exact lat/lon from fire_detections, sized by FRP, filtered by the slicers.',OR);
const lv=[['Critical','≥10 detections or ≥30 MW',RD],['High','≥5 or ≥10 MW','E65100'],['Moderate','≥2 detections',AM],['Low','1 detection','FDD835']];
lv.forEach((l,i)=>{s.addShape(pres.shapes.OVAL,{x:.7,y:4.2+i*.55,w:.35,h:.35,fill:{color:l[2]},line:{color:l[2]},objectName:'legend'});
 s.addText([{text:l[0]+'  ',options:{bold:true}},{text:l[1]}],{x:1.2,y:4.2+i*.55,w:6,h:.35,fontFace:F,fontSize:14,color:DK,isTextBox:true,margin:0,valign:'middle'});});
s.addText('Caveat: VIIRS detections are thermal anomalies, not confirmed wildfires (industrial heat and gas flares also register). Thresholds are analyst assumptions.',{x:7.2,y:4.2,w:5.5,h:1.8,fontFace:F,fontSize:13,color:GR,isTextBox:true,margin:0});
// 8 monitoring
s=pres.addSlide(); title(s,'Monitoring functionality','Warehouse-side signals; pipeline run status stays with the ingestion owner');
card(s,.6,1.8,3.9,2.6,'Availability & freshness','Row counts; latest detection; last load; last metrics update. WARN/CRIT at 6h/24h load age.',GN);
card(s,4.7,1.8,3.9,2.6,'12 data-quality checks','Nulls, invalid confidence, out-of-bbox, grid mismatch, duplicates, orphan alerts, metrics reconciliation.',AM);
card(s,8.8,1.8,3.9,2.6,'Not duplicated','Airflow and Kafka UI remain the source for job status. DB has no run-history table.',GR);
s.addText('Caveat: ingested_at / created_at are overwritten on upsert, so freshness reflects the last write.',{x:.6,y:4.9,w:12,h:.5,fontFace:F,fontSize:14,color:DK,isTextBox:true,margin:0});
// 8b real findings
s=pres.addSlide(); title(s,'Findings from the real data','304 detections, 28 Nov - 3 Dec 2026 (6 days) - thermal detections, not confirmed fires');
[['304','detections'],['731 MW','total FRP (max 50.2)'],['82.2%','at night'],['93','active 0.1° cells'],['6','HIGH alerts, 0 critical']].forEach((k,i)=>{const x=.6+i*2.45; s.addShape(pres.shapes.ROUNDED_RECTANGLE,{x,y:1.7,w:2.25,h:1.3,fill:{color:'FFFFFF'},line:{color:'E0D5CC',width:1},rectRadius:.08,objectName:'kpi'});
 s.addText(k[0],{x,y:1.75,w:2.25,h:.7,fontFace:F,fontSize:28,bold:true,color:OR,align:'center',isTextBox:true,margin:0}); s.addText(k[1],{x,y:2.45,w:2.25,h:.5,fontFace:F,fontSize:12,color:GR,align:'center',isTextBox:true,margin:0});});
s.addImage({path:'/home/claude/figs/map.png',x:.6,y:3.2,w:4.6,h:3.9,sizing:{type:'contain',w:4.6,h:3.9}});
s.addImage({path:'/home/claude/figs/daily.png',x:5.3,y:3.2,w:3.8,h:3.9,sizing:{type:'contain',w:3.8,h:3.9}});
s.addText('Top cells: 28.0_34.2 (19 detections), 30.7_33.8 (17) and 27.2_31.0 (14). A single 50.2 MW pixel on 3 Dec (nominal confidence) needs checking. About 5% of detections fall outside Egypt (rectangular bbox). Trends and anomalies need at least 7 days of data - not yet claimed.',{x:9.3,y:3.3,w:3.5,h:3.6,fontFace:F,fontSize:12.5,color:DK,isTextBox:true,margin:0,valign:'top'});
s.addNotes('Hotspot levels are analyst assumptions. Latest day (3 Dec) is partial.');
// 9 testing
s=pres.addSlide(); title(s,'Testing results','35 SQL-side tests (17 real data, 18 synthetic) + 7 Power BI Service tests, all passed');
const tt=[['Area','Tests','Result'],['View deployment & queries','T01, T16','Pass'],['KPI vs independent pandas calc','T02–T05, T17','Pass'],['Anomaly, alerts, hotspot rules','T06, T07, T15','Pass'],['Data-quality & staleness detection','T08–T11','Pass'],['Refresh (SQL side) & idempotency','T12–T14','Pass'],['Existing project unit tests','T18','Pass (4)']];
s.addTable(tt.map((r,i)=>r.map(c=>({text:c,options:{bold:i==0,color:i==0?'FFFFFF':DK,fill:{color:i==0?DK:(i%2?'FFFFFF':'FBE9E0')},fontFace:F,fontSize:13}}))),{x:.6,y:1.8,w:7.6,colW:[4,2.2,1.4],border:{type:'solid',color:'E0D5CC',pt:1}});
card(s,8.6,1.8,4.1,3.6,'Not executed','Gateway / first scheduled refresh, refresh from Desktop, map tooltips, PySpark tests, SQL tests on the original raw dump (re-run on a rebuilt copy instead). Power BI tests (PB01-PB16) are in the Testing Report, section 2c.',RD);
// 10 outcomes
s=pres.addSlide(); s.background={color:DK};
s.addText('Outcomes and next steps',{x:.7,y:.6,w:12,h:.8,fontFace:F,fontSize:32,bold:true,color:'FFFFFF',isTextBox:true,margin:0});
s.addText([
 {text:'Keep the pipeline running to collect 7+ days so trends and anomalies can be read',options:{bullet:true,breakLine:true}},
 {text:'Watch the first scheduled refresh and test a refresh from Desktop',options:{bullet:true,breakLine:true}},
 {text:'Re-run SQL suites R and S on the original warehouse dump',options:{bullet:true,breakLine:true}},
 {text:'Calibrate hotspot, anomaly and staleness thresholds on real data',options:{bullet:true,breakLine:true}},
 {text:'Rotate the API key and Fernet key shipped in the ZIP .env',options:{bullet:true}}],
 {x:.7,y:1.8,w:11.5,h:3.8,fontFace:F,fontSize:20,color:'FFE0CC',paraSpaceAfter:12,isTextBox:true,margin:0,valign:'top'});
pres.writeFile({fileName:'/home/claude/out/Presentation.pptx'}).then(()=>console.log('ok'));
