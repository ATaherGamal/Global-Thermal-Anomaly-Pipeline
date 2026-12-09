import sys,json,time
from playwright.sync_api import sync_playwright
f=sys.argv[1]
res=[]
def chk(n,ok,d=''): res.append({'id':n,'ok':bool(ok),'detail':str(d)}); print(('PASS' if ok else 'FAIL'),n,d)
with sync_playwright() as p:
    b=p.chromium.launch(executable_path='/usr/bin/google-chrome',args=['--no-sandbox'])
    ctx=b.new_context(viewport={'width':1440,'height':900},device_scale_factor=2)
    pg=ctx.new_page(); errs=[]
    pg.on('pageerror',lambda e:errs.append(str(e))); pg.on('console',lambda m:errs.append(m.text) if m.type=='error' else None)
    pg.goto('file://'+f); pg.wait_for_selector('[data-draw=map] svg'); time.sleep(1)
    txt=lambda sel: pg.inner_text(sel)
    chk('T01 no console errors',not errs,errs)
    kp=pg.evaluate("[...document.querySelectorAll('.kpi .v')].map(e=>e.innerText.replace(/\\s+/g,' '))")
    chk('T02 KPI values',[k.replace(' ','') for k in kp]==['43,739','817.79MW','21,308','18.3%'],kp)
    chk('T03 header sentence',all(x in txt('.nx-head p') for x in ['43,739','142,080','21,308','817.79']))
    n=pg.evaluate("document.querySelectorAll('[data-draw=map] svg circle').length")
    chk('T04 map bubbles = cells + 5 city dots',n==7846+5,n)
    lv=pg.evaluate("[...document.querySelectorAll('[data-draw=levels] li')].map(e=>e.innerText.replace(/\\s+/g,' '))")
    chk('T05 hotspot levels sum 21,308',sum(int(x.split()[-1].replace(',','')) for x in lv)==21308,lv)
    cl=pg.evaluate("[...document.querySelectorAll('[data-draw=classes] li')].map(e=>e.innerText.replace(/\\s+/g,' '))")
    chk('T06 FRP classes sum 142,080',sum(int(x.split()[-1].replace(',','')) for x in cl)==142080,cl)
    rows=pg.evaluate("document.querySelectorAll('[data-draw=toprows] tr').length")
    chk('T07 hotspot table 12 rows',rows==12,rows)
    sub0=txt('#s-alerts .sub')
    chk('T08 alerts subtitle once',sub0.count('Showing the')==1,sub0)
    pg.set_viewport_size({'width':1300,'height':900}); time.sleep(.6); pg.set_viewport_size({'width':1440,'height':900}); time.sleep(.6)
    chk('T09 subtitle not duplicated after resize',txt('#s-alerts .sub').count('Showing the')==1,txt('#s-alerts .sub'))
    chk('T10 alerts 12 cards',pg.evaluate("document.querySelectorAll('.al').length")==12)
    chk('T11 no "1 detections"',' 1 detections' not in txt('#s-alerts'))
    chk('T12 titles say UTC not UTC+2','UTC+2' not in pg.content().split('<script')[0] and 'UTC+2' not in pg.evaluate("document.body.innerText"))
    # tooltip hover on a bubble
    pg.evaluate("document.querySelector('#s-map').scrollIntoView()"); time.sleep(.3)
    box=pg.evaluate("(()=>{const c=[...document.querySelectorAll('[data-draw=map] svg circle')].find(c=>+c.getAttribute('r')>8);const r=c.getBoundingClientRect();return [r.x+r.width/2,r.y+r.height/2]})()")
    pg.mouse.move(box[0],box[1]); time.sleep(.3)
    tip=pg.evaluate("(()=>{const t=document.querySelector('[data-draw=map] .nx-tip');return t&&!t.hidden?t.innerText:''})()")
    chk('T13 map tooltip shows cell stats','detection' in tip and 'Strongest' in tip,tip.replace('\n',' | '))
    bh=pg.evaluate("document.querySelector('[data-draw=hours] svg rect:nth-child(3)')&&1")
    # map bbox inside card
    mb=pg.evaluate("(()=>{const s=document.querySelector('[data-draw=map] svg').getBoundingClientRect(),c=document.querySelector('#s-map').getBoundingClientRect();return [s.right<=c.right+1,s.left>=c.left-1]})()")
    chk('T14 map inside card',all(mb),mb)
    ctx.pages[0].locator('#s-map').screenshot(path='map_zoom.png')
    # sizes
    import os
    sz=os.path.getsize(f)/1e6
    chk('T15 file size < 2 MB',sz<2,round(sz,2))
    # responsive
    for w in (1024,768,390):
        pg.set_viewport_size({'width':w,'height':900}); time.sleep(.8)
        ov=pg.evaluate('document.documentElement.scrollWidth')
        chk(f'T16 no horizontal overflow @{w}',ov<=w,ov)
    pg.set_viewport_size({'width':390,'height':900}); time.sleep(.5)
    pg.screenshot(path='mobile.png',full_page=True)
    chk('T17 no errors after resizes',not errs,errs)
    b.close()
json.dump(res,open('t_af.json','w'),indent=1)
print(sum(r['ok'] for r in res),'/',len(res))
