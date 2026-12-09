const pptxgen = require('pptxgenjs'); const pres = new pptxgen(); pres.layout='LAYOUT_WIDE';
const ROOT=process.argv[2]; const DK='1F2A30',OR='E65100',LT='FFF8F2',GR='546E7A',F='Segoe UI';
function T(s,t,sub){s.background={color:LT};s.addText(t,{x:.6,y:.35,w:12.1,h:.8,fontFace:F,fontSize:30,bold:true,color:DK,margin:0});if(sub)s.addText(sub,{x:.6,y:1.1,w:12.1,h:.4,fontFace:F,fontSize:14,color:GR,margin:0});}
function B(s,items,x=.6,y=1.8,w=12.1,h=4.8,fs=17){s.addText(items.map(t=>({text:t,options:{bullet:true,breakLine:true}})),{x,y,w,h,fontFace:F,fontSize:fs,color:'37474F',valign:'top',margin:0,paraSpaceAfter:8});}
let s=pres.addSlide();s.background={color:DK};
s.addText('Fire Radar - Africa',{x:.7,y:2.0,w:11,h:1,fontFace:F,fontSize:44,bold:true,color:'FFFFFF',margin:0});
s.addText('NASA FIRMS thermal detections: pipeline, SQL analytics and dashboards. Data 5-9 Dec 2026',{x:.7,y:3.1,w:11,h:1,fontFace:F,fontSize:20,color:'FFCCBC',margin:0});
s=pres.addSlide();T(s,'What was built','Pipeline untouched; analytics is a read-only layer');
B(s,['NASA FIRMS VIIRS (NOAA-20) over Africa: 142,080 detections, 5-9 Dec 2026','Warehouse tables fire_detections, regional_metrics (43,896 windows), fire_alerts (14,104)','analytics.sql: 12 views and 14 KPI queries','Power BI report (6 pages) and an offline HTML dashboard on the same data','Live site: https://fire-radar-orpin.vercel.app (redeploy the new index.html to show Africa)']);
s=pres.addSlide();T(s,'Architecture');
B(s,['FIRMS API -> producer (hourly DAG) -> Kafka nasa-fires -> Spark Streaming -> PostgreSQL','Schema analytics (12 views) reads the three tables; dropping it does not affect the pipeline','Outputs: Power BI (Import) and HTML dashboard from the same CSV exports','Spark rules: event alert = high confidence and FRP > 10 MW; cluster alert = >= 5 detections or avg FRP >= 15 MW per 0.1 degree cell and hour']);
s=pres.addSlide();T(s,'Headline numbers','5-9 Dec 2026 (9 Dec partial)');
[['142,080','detections'],['21,308','active 0.1° cells'],['817.79 MW','strongest detection'],['14,104','alerts (3,478 critical)']].forEach((c,i)=>{const x=.6+i*3.1;s.addShape(pres.shapes.ROUNDED_RECTANGLE,{x,y:1.9,w:2.9,h:1.6,fill:{color:'FFFFFF'},line:{color:'E0D5CC'},rectRadius:.1});s.addText(c[0],{x,y:2.0,w:2.9,h:.9,fontFace:F,fontSize:30,bold:true,color:OR,align:'center'});s.addText(c[1],{x,y:2.9,w:2.9,h:.5,fontFace:F,fontSize:14,color:GR,align:'center'});});
B(s,['Strongest cell: -1.4_29.2 (427 detections, 7,316 MW); most detections at 10-12 UTC','Hotspot levels: 4,540 Critical, 5,434 High, 5,504 Moderate, 5,830 Low'],.6,4.0,12.1,2.5);
s=pres.addSlide();T(s,'Map of detections');s.addImage({path:ROOT+'/Supporting/figs/map.png',x:3.6,y:1.4,w:6,h:5.7});
s=pres.addSlide();T(s,'Dashboard');s.addImage({path:ROOT+'/Dashboard/Dashboard_Screenshot.png',x:4.2,y:1.2,w:4.9,h:6.1,sizing:{type:'contain',w:4.9,h:6.1}});
s=pres.addSlide();T(s,'Testing','Everything below was run');
B(s,['Suite A: 20 of 20 - every KPI, cell, alert and export recomputed with pandas from the raw NASA file','Suite H: 19 of 19 - HTML dashboard in headless Chrome','Power BI Desktop: 9 manual checks on the refreshed Africa file, 9 pass','Not tested: Power BI Service, scheduled refresh, a real Kafka/Spark run']);
s=pres.addSlide();T(s,'Honest limits');
B(s,['Only 5 days: no weekly trend, no anomaly flags yet','Warehouse built with a Python port of the Spark job (FIRMS host not reachable from the build environment); verified against pandas, not against a Spark run','Pipeline-health throughput reflects a one-off bulk load','NOAA-20 only (SNPP returned no rows)','Detections are thermal anomalies, not confirmed fires'],.6,1.6,12.1,5,16);
pres.writeFile({fileName:ROOT+'/Presentation.pptx'}).then(()=>console.log('deck ok'));
