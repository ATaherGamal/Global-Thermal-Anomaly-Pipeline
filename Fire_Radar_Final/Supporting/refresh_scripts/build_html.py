"""Rebuild the HTML dashboard from the 12 view CSVs.
Usage: python build_html.py <folder_with_csvs> <output.html>"""
import json,base64,sys,os
H=os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0,H)
from gen_data import build
S,out=sys.argv[1],sys.argv[2]
d=build(S)
data={'kpi':[d['kpi']],'daily':d['daily'],'hotspots':d['hot'],'alerts':d['alerts'],
 'points':[dict(zip(['lon','lat','frp','day_night','frp_class','event_date','hour_cairo'],r)) for r in d['pts']]}
rd=lambda f:open(os.path.join(H,f),encoding='utf-8').read()
logo='data:image/svg+xml;base64,'+base64.b64encode(open(os.path.join(H,'nasa_logo.svg'),'rb').read()).decode()
t=rd('template.html').replace('__DATA__',json.dumps(data,separators=(',',':'))).replace('__GEO__',rd('geo_small.json')).replace('__LOGO__',logo).replace('__D3__',rd('d3.min.js'))
open(out,'w',encoding='utf-8').write(t);print('built',len(t))
