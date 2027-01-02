import sys; sys.path.insert(0,'.')
from analyse import *
import analyse
O=build(False); month=lambda o:o['r']['filed'][:7]; late=lambda o:o['ie']-1
P=[o for o in O if pnl(o,o['i0']) is not None]
def mk(o,i,b):  # benchmark return over the holding period of a trade opened at i
    p=o['px']; last=late(o); m=o['mkt'][b]; j=max(i,last)
    if o['term']: j=min(o['it'],len(p.d)-1)
    if j<=i: return 0.
    a,z=m.on_or_before(p.d[i]),m.on_or_before(p.d[j]); return (m.c[z]+m.divs(a,z))/m.c[a]-1
def hp(o,i,b,rule='top'):
    x=pnl(o,i,rule); return 0. if x==0 else x-mk(o,i,b)
G=[month(o) for o in P]
print('worst 1-before:',sorted((round(pnl(o,late(o))*100,1),o['r']['ticker'],o['r']['filed'],o['term']) for o in P)[:8])
print('worst filing  :',sorted((round(pnl(o,o['i0'])*100,1),o['r']['ticker'],o['r']['filed'],o['term']) for o in P)[:8])
print('\nPAIRED filing minus 1-before')
for b in ('SPY','IWM'): print(line('market-hedged '+b,[hp(o,o['i0'],b)-hp(o,late(o),b) for o in P],G))
Q=[o for o in P if o['units']*o['px'].c[o['i0']]>=1]; q=[month(o) for o in Q]
print(line('price >= $1, unhedged',[pnl(o,o['i0'])-pnl(o,late(o)) for o in Q],q))
for b in ('SPY','IWM'): print(line('price >= $1, hedged '+b,[hp(o,o['i0'],b)-hp(o,late(o),b) for o in Q],q))
print('\nALL ENTRIES vs 1-before, price >= $1, hedged IWM, Holm over 8')
ps=[];L=[]
for e in ENTRIES[:-1]:
    x=[hp(o,idx(o,e),'IWM')-hp(o,late(o),'IWM') for o in Q]; L.append(line(e[0],x,q)); ps.append(cluster_p(x,q))
adj=np.empty(8); m=0
for k,j in enumerate(np.argsort(ps)): m=max(m,min(1,ps[j]*(8-k))); adj[j]=m
for l,a in zip(L,adj): print(l,'holm=%.3f'%a)
print('\nDOLLARS filing minus 1-before')
d=np.array([usd(o,o['i0'])-usd(o,late(o)) for o in P]); k=np.argsort(-abs(d))
print('largest',[(P[i]['r']['ticker'],P[i]['r']['filed'][:4],round(d[i])) for i in k[:8]])
for n in (0,5,10): i=np.sort(k[n:]); print('drop top',n,'mean $%.1f median $%.1f p=%.4f'%(d[i].mean(),np.median(d[i]),cluster_p(d[i],[G[z] for z in i])))
h=np.array([99*o['units']*(o['px'].c[o['i0']]*hp(o,o['i0'],'IWM')-o['px'].c[late(o)]*hp(o,late(o),'IWM')) for o in P])
print('hedged $: mean %.1f median %.1f p=%.4f'%(h.mean(),np.median(h),cluster_p(h,G)))
print('\nIS THE LATE TRADE REAL? 1-before, price >= $1')
for c in (10,25,50,100):
    analyse.C=c/1e4
    for rule in ('top','floor'):
        S=[o for o in Q if pnl(o,late(o),rule)!=0]; print(line('%dbp %s'%(c,rule),[pnl(o,late(o),rule) for o in S],[month(o) for o in S]))
analyse.C=.001
print('\nBY WHERE THE PRICE SITS IN THE RANGE (Dutch only), 1-before and at filing')
for lab,f in (('1 before',late),('filing',lambda o:o['i0'])):
    for a,b in ((-9,0),(0,.5),(.5,1)):
        S=[o for o in Q if o['lo']!=o['hi'] and pnl(o,f(o))!=0 and a<=(o['px'].c[f(o)]-top_at(o,f(o),1))/(top_at(o,f(o),2)-top_at(o,f(o),1))<b]
        x=[pnl(o,f(o)) for o in S]; print(line('%s, position %s-%s'%(lab,'below' if a<0 else a,b),x,[month(o) for o in S]),'worst %.0f%%'%(min(x)*100))
print('\nLOSERS'); 
for lab,f in (('filing',lambda o:o['i0']),('5 before',lambda o:o['ie']-5),('3 before',lambda o:o['ie']-3),('1 before',late)):
    for rule in ('top','floor'):
        x=np.array([pnl(o,f(o),rule) for o in Q]); x=x[x!=0]; print(lab,rule,'trades',len(x),'losers %.0f%% avg loss %.1f%% worst %.0f%%'%((x<0).mean()*100,x[x<0].mean()*100,x.min()*100))
x=np.array([hp(o,o['i0'],'IWM')-hp(o,late(o),'IWM') for o in Q]); ci=boot(x,q); print('\ndetectable at 80%% power: about %.1f%%'%(2.8*(ci[1]-ci[0])/3.92*100))
