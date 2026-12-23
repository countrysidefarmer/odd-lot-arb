import json
import sys; sys.path.insert(0,".")
from analyse import *
rows=json.load(open(HERE/'extracted.json'))
O=build(); ok={o['r']['acc'] for o in O}
print('--- extreme or odd payoffs')
for o in O:
    e=o['ie']-1; x=pnl(o,o['i0']); y=pnl(o,e)
    if o['term'] or (x is not None and (abs(x)>.2 or abs(y)>.08)): r=o['r'];print(r['ticker'],r['acc'],r['filed'],o['lo'],o['hi'],'clr',o['clear'],'px0 %.2f px1 %.2f'%(o['px'].raw(o['i0']),o['px'].raw(e)),'exp',r['expiry0'],r['expiry'],'TERM '+str(r['term'][0][0])+' '+r['term'][0][2][:330] if o['term'] else '')
print('--- no payoff')
for o in O:
    if o['clear'] is None and not o['term']: r=o['r'];print(r['ticker'],r['acc'],r['filed'],o['lo'],o['hi'],r['expiry'],'amend',[a[0] for a in r['amend']][-3:],r['clear_cands'][-3:])
print('--- price mismatch / no quote / missing terms')
for r in rows:
    if r['status']!='ok' or r['nav'] or not r['odd_lot'] or r['acc'] in ok: continue
    s=''
    try:
        p=Px(r['ticker'])
        if r['quotes']:
            i=p.on_or_before(date.fromisoformat(r['quotes'][0][0])); s='yahoo raw %.2f adj %.2f first %s'%(p.raw(i),p.c[i],p.d[0])
        else: s='first %s'%p.d[0]
    except FileNotFoundError: s='nofile'
    print(r['ticker'],r['name'][:22],r['acc'],r['filed'],r.get('lo'),r.get('hi'),r.get('expiry0'),r['quotes'][:2],s)

print('--- every termination phrase')
for r in rows:
    if r.get('term') and r['odd_lot'] and not r['nav']: print(r['ticker'],r['acc'],r['filed'],r.get('expiry'),'in' if r['acc'] in ok else 'out','cands',Counter(c[2] for c in r['clear_cands']).most_common(2),'|',r['term'][0][0],r['term'][0][2][:260])
