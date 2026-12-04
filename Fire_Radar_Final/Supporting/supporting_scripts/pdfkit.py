from reportlab.lib.pagesizes import A4
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import cm
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak, Preformatted, KeepTogether
ORANGE=colors.HexColor('#E65100'); DARK=colors.HexColor('#263238')
ss=getSampleStyleSheet()
H1=ParagraphStyle('H1',parent=ss['Heading1'],textColor=ORANGE,fontSize=17,spaceBefore=10,spaceAfter=6)
H2=ParagraphStyle('H2',parent=ss['Heading2'],textColor=DARK,fontSize=12.5,spaceBefore=8,spaceAfter=4)
B=ParagraphStyle('B',parent=ss['BodyText'],fontSize=9.5,leading=13)
SM=ParagraphStyle('SM',parent=B,fontSize=8,leading=10)
BUL=ParagraphStyle('BUL',parent=B,leftIndent=14,bulletIndent=4)
CODE=ParagraphStyle('CODE',parent=ss['Code'],fontSize=7.5,leading=9,backColor=colors.HexColor('#F5F5F5'),borderPadding=4)
def P(t,s=B): return Paragraph(t,s)
def bullets(items): return [Paragraph(i,BUL,bulletText='•') for i in items]
def table(rows,widths,head=True,font=8):
    data=[[Paragraph(str(c),ParagraphStyle('c',parent=SM,fontSize=font,leading=font+2,textColor=colors.white if (head and i==0) else colors.black)) for c in r] for i,r in enumerate(rows)]
    t=Table(data,colWidths=[w*cm for w in widths],repeatRows=1 if head else 0)
    st=[('GRID',(0,0),(-1,-1),0.4,colors.HexColor('#B0BEC5')),('VALIGN',(0,0),(-1,-1),'TOP')]
    if head: st+= [('BACKGROUND',(0,0),(-1,0),DARK)]
    t.setStyle(TableStyle(st)); return t
def build(path,title,subtitle,story):
    def foot(c,d):
        c.saveState(); c.setFont('Helvetica',7.5); c.setFillColor(colors.grey)
        c.drawString(2*cm,1.2*cm,f"{title} - NASA FIRMS Fire Radar"); c.drawRightString(19*cm,1.2*cm,f"Page {d.page}"); c.restoreState()
    doc=SimpleDocTemplate(path,pagesize=A4,leftMargin=2*cm,rightMargin=2*cm,topMargin=1.8*cm,bottomMargin=1.8*cm,title=title)
    head=[Spacer(1,3*cm),Paragraph(title,ParagraphStyle('T',parent=H1,fontSize=26)),Paragraph(subtitle,ParagraphStyle('S',parent=B,fontSize=12)),Spacer(1,.5*cm)]
    doc.build(head+story,onFirstPage=foot,onLaterPages=foot)
