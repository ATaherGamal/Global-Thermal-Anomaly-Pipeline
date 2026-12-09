import json,re,collections,math,sys
SRC='a/Fire_Radar_Final/Dashboard/NASA_FireRadar_Dashboard.html'
OUT=sys.argv[1]
s=open(SRC,encoding='utf8').read()
D=json.load(open('D.json'))
pts=D['points']; kpi=D['kpi'][0]
STEP=0.25
cells={}
for p in pts:
    k=(math.floor(p['lat']/STEP),math.floor(p['lon']/STEP))
    c=cells.setdefault(k,[0,0.0,0.0])
    c[0]+=1; c[1]+=p['frp']; c[2]=max(c[2],p['frp'])
cell_rows=[{'lon':round((k[1]+.5)*STEP,3),'lat':round((k[0]+.5)*STEP,3),'n':v[0],'frp':round(v[1],2),'max':round(v[2],2)} for k,v in cells.items()]
classes=[{'frp_class':a[0][2:],'detections':a[1]} for a in sorted(collections.Counter(p['frp_class'] for p in pts).items())]
hrs=[{'hour':h,'night':0,'day':0} for h in range(24)]
for p in pts:
    h=(p['hour_cairo']-2)%24
    hrs[h]['night' if p['day_night']=='Night' else 'day']+=1
lv=['Critical','High','Moderate','Low']
levels=[{'hotspot_level':l,'cells':sum(1 for h in D['hotspots'] if h['hotspot_level']==l)} for l in lv]
top=sorted(D['hotspots'],key=lambda h:-h['total_frp_mw'])[:12]
topHot=[{k:h[k] for k in ('region_grid','hotspot_level','detections_all','total_frp_mw','max_frp_all')} for h in top]
new={'kpi':D['kpi'],'daily':D['daily'],'levels':levels,'classes':classes,'hours':hrs,'topHot':topHot,'cells':cell_rows,'alerts':D['alerts'][:12]}
# sanity: totals preserved
assert sum(c['n'] for c in cell_rows)==kpi['total_detections']
assert sum(c['detections'] for c in classes)==kpi['total_detections']
assert sum(h['night']+h['day'] for h in hrs)==kpi['total_detections']
assert abs(sum(c['frp'] for c in cell_rows)-kpi['total_frp_mw'])<5
assert sum(l['cells'] for l in levels)==kpi['active_grid_cells']
i=s.find('const __D=')+len('const __D=')
_,end=json.JSONDecoder().raw_decode(s[i:])
s=s[:i]+json.dumps(new,separators=(',',':'))+s[i+end:]
def sub(old,new_,count=1):
    global s
    assert s.count(old)>=1,old[:70]
    s=s.replace(old,new_) if count==0 else s.replace(old,new_,count)
# drop calcs (now precomputed)
for n in ('levels','classes','hours','topHot'):
    s,k=re.subn(r"dash\.calc\('%s',\{.*?\}\);\n"%n,'',s,count=1,flags=re.S); assert k==1,n
# map
sub("rows('points',el)","rows('cells',el)")
sub("'Map of '+d.length+' fire detections inside Africa'","'Map of '+F(dash.data('kpi').data[0].total_detections)+' fire detections inside Africa, grouped in '+d.length+' cells'")
sub("const r=d3.scaleSqrt([0,d3.max(d,p=>p.frp)],[2.5,11]);const col=p=>p.frp>=10?C.red:p.frp>=5?C.amber:C.lo;",
    "const r=d3.scaleSqrt([0,d3.max(d,p=>p.frp)],[2,10]);const col=p=>p.max>=10?C.red:p.max>=5?C.amber:C.lo;")
j=s.find(".on('mousemove',(e,p)=>showTip(el,tip,['FRP '")
k=s.find(".on('mouseleave'",j)
s=s[:j]+".on('mousemove',(e,p)=>showTip(el,tip,[F(p.n)+(p.n===1?' detection':' detections')+' · '+F1(p.frp)+' MW total','Strongest: '+F2(p.max)+' MW',fmtLL(p.lat,p.lon)],e))"+s[k:]
sub(".attr('fill-opacity',.85).attr('stroke',C.pn).attr('stroke-width',1)",".attr('fill-opacity',.8).attr('stroke',C.pn).attr('stroke-width',.6)")
# hours
sub("+':00 UTC+2'","+':00 UTC'",0)
# alerts
sub("if(sub&&d.length>CAP)sub.textContent=sub.textContent+' Showing the '+CAP+' most recent of '+F(d.length)+'.';",
    "const tot=dash.data('kpi').data[0].total_alerts;if(sub&&tot>CAP){if(!sub.dataset.base)sub.dataset.base=sub.textContent;sub.textContent=sub.dataset.base+' Showing the '+CAP+' most recent of '+F(tot)+'.';}")
sub("p.textContent=a.alert_message;","p.textContent=String(a.alert_message).replace(/\\b1 detections\\b/,'1 detection');")
# markup text
sub("Detections by hour of day (UTC+2)","Detections by hour of day (UTC)")
sub("Each bubble is one real detection placed on the map of Africa; bigger means stronger.","Detections grouped in 0.25° cells (about 28 km). Bigger bubble means more total fire power; colour shows the strongest detection in the cell.")
sub("High 10–30</span>","High ≥ 10</span>")
sub("<h2>Top 8 hotspot cells</h2>","<h2>Top 12 hotspot cells</h2>")
sub("Hours are UTC+2.","Hours are UTC.")
sub("<section class='nx-card c4'><h2>Grid cells by hotspot level","<section class='nx-card c4 fl'><h2>Grid cells by hotspot level")
sub("<section class='nx-card c4'><h2>Detections by fire power","<section class='nx-card c4 fl'><h2>Detections by fire power")
# css
sub(".nx-empty{",".fl{display:flex;flex-direction:column}.fl .nx-chart{flex:1;display:flex;align-items:center;justify-content:center}\n@media(min-width:1101px){.nx-alerts{grid-template-columns:repeat(2,minmax(0,1fr))}}\n.nx-empty{")
open(OUT,'w',encoding='utf8').write(s)
print(OUT,len(s)/1e6,'MB cells',len(cell_rows))
