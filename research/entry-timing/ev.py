"""Expected value per offer after a cost of cash. Skipped offers count as 0. Cash is tied up from purchase to 5 calendar days after final expiry (assumed payment lag)."""
import sys; sys.path.insert(0,'.')
from analyse import *
PAYLAG=5
O=build(False); month=lambda o:o['r']['filed'][:7]; late=lambda o:o['ie']-1
P=[o for o in O if pnl(o,o['i0']) is not None and o['units']*o['px'].c[o['i0']]>=1]; G=[month(o) for o in P]
def days(o,i):
    p=o['px']; last=late(o)
    if o['term']: e=p.d[min(o['it'],len(p.d)-1)]
    elif i<last and p.c[last]>top_at(o,last): e=p.d[last]
    else: e=o['final']+timedelta(days=PAYLAG)
    return max(1,(e-p.d[i]).days)
def mret(o,i):
    p=o['px']; m=o['mkt']['IWM']; e=p.d[i]+timedelta(days=days(o,i)); a,z=m.on_or_before(p.d[i]),m.on_or_before(e); return (m.c[z]+m.divs(a,z))/m.c[a]-1
def net(o,i,r,rule='top'):
    x=pnl(o,i,rule)
    if x==0: return 0.
    return x-(mret(o,i) if r=='IWM' else r*days(o,i)/365)
val=lambda o,i:99*o['units']*o['px'].c[i]
E_=[("filing","s",0),("+5 days","s",5)]+[("%d before"%k,"e",k) for k in (10,7,5,4,3,2,1)]
print('offers',len(P),'years 2001-2026')
for rule in ('top','floor'):
    print('\nrule',rule,'| EV per offer seen, %  (0/5/10/20/30%% annual cost, IWM return as cost) | $ per offer at 0/10/20%% | trades, avg cash days, avg $ tied up')
    for e in E_:
        T=[o for o in P if pnl(o,idx(o,e),rule)!=0]
        v=[np.mean([net(o,idx(o,e),r,rule) for o in P])*100 for r in (0,.05,.1,.2,.3,'IWM')]
        u=[np.mean([net(o,idx(o,e),r,rule)*val(o,idx(o,e)) for o in P]) for r in (0,.1,.2)]
        w=[pnl(o,idx(o,e),rule) for o in T]; dd=[days(o,idx(o,e)) for o in T]
        print('%-9s'%e[0],' '.join('%5.2f'%x for x in v),'|',' '.join('%6.1f'%x for x in u),'| %d %.0fd $%.0f  simple annualised %.0f%%'%(len(T),np.mean(dd),np.mean([val(o,idx(o,e)) for o in T]),np.sum(w)/np.sum(dd)*36500))
print('\nbest-vs-other, 10% cost, % per offer, top rule')
k5=("5 before","e",5)
for e in E_:
    if e!=k5: print(line('5 before minus '+e[0],[net(o,idx(o,k5),.1)-net(o,idx(o,e),.1) for o in P],G))
print('\nbreakeven annual cost at which filing entry = N-before (avg % per offer)')
for k in (10,5,3,1):
    e=("","e",k); a=np.mean([pnl(o,o['i0'])-pnl(o,idx(o,e)) for o in P]); d=np.mean([(days(o,o['i0']) if pnl(o,o['i0'])!=0 else 0)-(days(o,idx(o,e)) if pnl(o,idx(o,e))!=0 else 0) for o in P]); print(k,'before: %.0f%%'%(a/d*36500))
print('\nstability of best day at 10% cost'); 
for n,f in (('2001-12',lambda y:y<'2013'),('2013-19',lambda y:'2013'<=y<'2020'),('2020-26',lambda y:y>='2020')):
    S=[o for o in P if f(o['r']['filed'])]; print(n,len(S),{e[0]:round(np.mean([net(o,idx(o,e),.1) for o in S])*100,2) for e in E_})
