"""BARTOLO daily Kalshi prop scan: rule triggers + order flow + liquidity watch.
Usage: python3 prop_scan.py [YYYY-MM-DD ...]   (default: today and tomorrow, ET)
Writes scan_<stamp>.md (watchlist), appends scan_log.jsonl (every trigger, for grading), keeps state/ for 'since last scan' flow.
Public endpoints only (Kalshi, MLB StatsAPI, Action Network). Never places orders."""
import sys,os,json,time,math,datetime as dt,urllib.request,concurrent.futures as cf,collections,unicodedata,re
import numpy as np
from scipy import stats,optimize
API="https://api.elections.kalshi.com/trade-api/v2"; MLB="https://statsapi.mlb.com/api/v1"
HERE=os.environ.get('SCAN_DIR') or os.path.dirname(os.path.abspath(__file__)); os.makedirs(HERE,exist_ok=True); ST=os.path.join(HERE,'state'); os.makedirs(ST,exist_ok=True)
MON=['JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC']
PSER={'KXMLBKS':'K','KXMLBOUTS':'OUTS','KXMLBHA':'HA','KXMLBWA':'BB'}
HSER={'KXMLBHIT':'H','KXMLBTB':'TB','KXMLBHR':'HR','KXMLBHRR':'HRR','KXMLBRBI':'RBI'}
GSER=['KXMLBRFI','KXMLBTOTAL','KXMLBF5TOTAL','KXMLBF7','KXMLBEXTRAS']
BIG=1000; MOVE=0.05; IMB=3.0; MINDEP=200

# PROCESS_RULES 10/14 rule 1: named constants come from constants.json (repo root, or next to this script). Hard-coded values below are fallbacks only.
def _load_constants():
    for c in (os.path.join(HERE,'..','constants.json'),os.path.join(HERE,'constants.json'),os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','constants.json')):
        try: return {k:v['value'] for k,v in json.load(open(c)).items() if isinstance(v,dict) and 'value' in v}
        except Exception: pass
    print('constants.json not found: using in-script fallbacks'); return {}
CONST=_load_constants()
def K_(name,default): return CONST.get(name,default)
fee=lambda p:0.07*p*(1-p)
nz=lambda s: unicodedata.normalize('NFKD',s or '').encode('ascii','ignore').decode().lower().replace('.','').replace(' jr','').replace("'",'').strip()
def g(u,hdr=None):
    for i in range(6):
        try: return json.load(urllib.request.urlopen(urllib.request.Request(u,headers=hdr or {'User-Agent':'Mozilla/5.0'}),timeout=40))
        except urllib.error.HTTPError as e:
            if e.code==404: return {}
            time.sleep(1.5*(i+1))
        except Exception: time.sleep(1.5*(i+1))
    return {}
now=dt.datetime.now(dt.timezone.utc); et_now=now-dt.timedelta(hours=4)
dates=[dt.date.fromisoformat(x) for x in sys.argv[1:]] or [et_now.date(),et_now.date()+dt.timedelta(days=1)]
codes={d.strftime('%y')+MON[d.month-1]+d.strftime('%d'):d for d in dates}
# Real first pitch from MLB (Bartolo 10/14): Kalshi game codes keep the time set at listing, so a moved game (TB @ CLE ALCS G3,
# 6 PM -> 1 PM for weather; ticker still says 1800) would pass the ticker-time check while in progress. Use the EARLIER of the two.
_TN={'CHW':'CWS','ARI':'AZ','WAS':'WSH','WSN':'WSH','OAK':'ATH','KCR':'KC','SDP':'SD','SFG':'SF','TBR':'TB'}
_MLB_FP={}
try:
    for _d in dates:
        for _dd in g(f"{MLB}/schedule?sportId=1&date={_d}&hydrate=team").get('dates',[]):
            for _gm in _dd['games']:
                _a=_TN.get(_gm['teams']['away']['team'].get('abbreviation'),_gm['teams']['away']['team'].get('abbreviation'))
                _h=_TN.get(_gm['teams']['home']['team'].get('abbreviation'),_gm['teams']['home']['team'].get('abbreviation'))
                _t=dt.datetime.fromisoformat(_gm['gameDate'].replace('Z','+00:00'))
                _k=(str(_d),_a+_h); _MLB_FP[_k]=min(_MLB_FP.get(_k,_t),_t)
except Exception as _e: print('MLB first-pitch map skipped:',_e)
def _mlb_fp(ev):
    m=re.match(r'^(\d\d)([A-Z]{3})(\d\d)\d{4}([A-Z]+?)(G\d)?$',str(ev or '').split('-',1)[-1].split('-')[0])
    if not m or m.group(2) not in MON: return None
    d=dt.date(2000+int(m.group(1)),MON.index(m.group(2))+1,int(m.group(3))); t=m.group(4)
    for i in range(2,len(t)-1):
        k=(str(d),_TN.get(t[:i],t[:i])+_TN.get(t[i:],t[i:]))
        if k in _MLB_FP: return _MLB_FP[k]
    return None
# ---------- 1. markets ----------
def pregame(ev):
    """True only before first pitch (ticker time is ET). Kalshi keeps game markets open in-game; never scan those."""
    m=re.search(r'-(\d\d)([A-Z]{3})(\d\d)(\d\d)(\d\d)',ev)
    if not m: return False
    t=dt.datetime(2000+int(m.group(1)),MON.index(m.group(2))+1,int(m.group(3)),int(m.group(4)),int(m.group(5)),tzinfo=dt.timezone(dt.timedelta(hours=-4)))
    mf=_mlb_fp(ev)
    if mf is not None: t=mf          # MLB's scheduled first pitch is authoritative (games move earlier AND later; 10/16 G4 listed 6 PM, played 8 PM)
    return now < t - dt.timedelta(minutes=2)
def series_markets(s):
    out=[];cur=''
    while True:
        d=g(f"{API}/markets?series_ticker={s}&status=open&limit=1000"+(f"&cursor={cur}" if cur else ""))
        out+=[m for m in d.get('markets',[]) if any(c in m['event_ticker'] for c in codes) and pregame(m['event_ticker'])]; cur=d.get('cursor')
        if not cur or not d.get('markets'): break
    return [(s,m) for m in out]
MK=[]
with cf.ThreadPoolExecutor(6) as ex:
    for L in ex.map(series_markets,list(PSER)+list(HSER)+GSER): MK+=L
prev=json.load(open(os.path.join(ST,'last.json'))) if os.path.exists(os.path.join(ST,'last.json')) else {}
def one(sm):
    s,m=sm; t=m['ticker']
    ob=g(f"{API}/markets/{t}/orderbook").get('orderbook_fp') or {}
    yes=[(float(p),float(q)) for p,q in ob.get('yes_dollars') or []]; no=[(float(p),float(q)) for p,q in ob.get('no_dollars') or []]
    bb=max([p for p,_ in yes],default=0.0); nb=max([p for p,_ in no],default=0.0); ba=1-nb if nb else 1.0
    dep=lambda L,top,w: sum(q*p for p,q in L if p>=top-w+1e-9)
    since=prev.get(t,{}).get('last_ts','1970')
    tr=[];cur=''
    for _ in range(30):
        d=g(f"{API}/markets/trades?ticker={t}&limit=1000"+(f"&cursor={cur}" if cur else "")); B=d.get('trades',[]); tr+=B; cur=d.get('cursor')
        if not cur: break
    new=[x for x in tr if x['created_time']>since]
    def flow(T):
        y=sum(float(x['count_fp'])*float(x['yes_price_dollars']) for x in T if x['taker_side']=='yes')
        n=sum(float(x['count_fp'])*(1-float(x['yes_price_dollars'])) for x in T if x['taker_side']=='no'); return y,n
    big=[];big_all=[]
    for x in tr:
        q=float(x['count_fp']); p=float(x['yes_price_dollars']); side=x['taker_side'].upper(); notl=q*p if side=='YES' else q*(1-p)
        if notl>=BIG:
            b=dict(ts=x['created_time'][5:16],side=side,usd=round(notl),px=p); big_all.append(b)
            if x['created_time']>since: big.append(b)
    fy,fn=flow(tr); ny,nn=flow(new)
    return dict(series=s,ticker=t,event=m['event_ticker'],title=m.get('title',''),strike=m.get('floor_strike'),bid=bb,ask=ba,mid=(bb+ba)/2 if bb else None,
        dy3=dep(yes,bb,.03),dn3=dep(no,nb,.03),dy10=dep(yes,bb,.10),dn10=dep(no,nb,.10),vol=float(m.get('volume_fp') or 0),
        fy=fy,fn=fn,ny=ny,nn=nn,big=big,big_all=big_all,last_ts=tr[0]['created_time'] if tr else since,prev_mid=prev.get(t,{}).get('mid'))
with cf.ThreadPoolExecutor(8) as ex: R=list(ex.map(one,MK))
json.dump({r['ticker']:dict(mid=r['mid'],last_ts=r['last_ts']) for r in R},open(os.path.join(ST,'last.json'),'w'))
print('markets',len(R),'codes',list(codes))
# ---------- 2. pitchers: ladders + season stats ----------
pname=lambda r: r['title'].split(':')[0].strip()
lad=collections.defaultdict(list)
for r in R:
    if r['series'] in PSER and r['mid'] is not None: lad[(r['event'].split('-',1)[1],pname(r),PSER[r['series']])].append(r)
pp={}; PTEAM={}
for d in dates:
    s=g(f"{MLB}/schedule?sportId=1&date={d}&hydrate=probablePitcher,team")
    for dd in s.get('dates',[]):
        for gm in dd['games']:
            for side in ('away','home'):
                p=gm['teams'][side].get('probablePitcher')
                if p: pp[nz(p['fullName'])]=p['id']; PTEAM[nz(p['fullName'])]=gm['teams'][side]['team'].get('abbreviation')
# Fable 10/25: manager leash tiers (postseason starts 2021-26, mean BF by the 2026 manager; short < 18.5, long >= 20). Rebuilt by Bartolo after each Series game.
MGR={}
for _mp in (os.path.join(os.path.dirname(os.path.abspath(__file__)),'manager_leash.json'),os.path.join(HERE,'manager_leash.json')):   # scripts/ (next to sub_risk_2026.json) first; SCAN_DIR is data/prop_scan in CI
    try: MGR=json.load(open(_mp))['teams']; break
    except Exception: pass
if not MGR: print('manager_leash.json missing: no MANAGER LEASH rows')
def leash(team): return (MGR.get(team) or {}).get('tier')
def season(pid):
    d=g(f"{MLB}/people/{pid}/stats?stats=season&group=pitching&season=2026&gameType=R")
    try: s=d['stats'][0]['splits'][0]['stat']
    except Exception: return None
    gs=s.get('gamesStarted',0)
    if not gs: return None
    ip=s['inningsPitched']; outs=int(ip.split('.')[0])*3+int(ip.split('.')[1] if '.' in ip else 0)
    # starts-only approximation: season totals over starts (relief outs inflate it slightly for swingmen)
    return dict(gs=gs,g=s.get('gamesPlayed'),k_gs=s['strikeOuts']/gs if s.get('gamesPlayed')==gs else None,outs_gs=outs/gs if s.get('gamesPlayed')==gs else None,
                k_tot=s['strikeOuts'],outs_tot=outs)
def season_starts(pid):
    """Per-start averages from the game log (starts only)."""
    d=g(f"{MLB}/people/{pid}/stats?stats=gameLog&group=pitching&season=2026&gameType=R")
    try: L=d['stats'][0]['splits']
    except Exception: return None
    S=[x['stat'] for x in L if x['stat'].get('gamesStarted')==1]
    if not S: return None
    o=lambda s: int(s['inningsPitched'].split('.')[0])*3+int(s['inningsPitched'].split('.')[1])
    return dict(gs=len(S),k_gs=sum(s['strikeOuts'] for s in S)/len(S),outs_gs=sum(o(s) for s in S)/len(S),
                l5_outs=sum(o(s) for s in S[-5:])/min(5,len(S)),bb_pct=sum(s.get('baseOnBalls',0) for s in S)/max(1,sum(s.get('battersFaced',0) for s in S)),l5_pitches=sum(s.get('numberOfPitches',0) for s in S[-5:])/min(5,len(S)))
def ladder_mean(rs,kind):
    rs=sorted(rs,key=lambda r:r['strike']); th=np.array([r['strike']+0.5 for r in rs]); mid=np.clip(np.array([r['mid'] for r in rs]),.01,.99)
    if kind=='OUTS':   # normal with continuity correction
        if len(rs)<3:   # one or two rungs: fix the spread at the 2026 starter sd (3.5 outs) and solve the mean
            def loss1(p): return np.sum((stats.norm.sf(th-0.5,p[0],3.5)-mid)**2)
            return optimize.minimize(loss1,[float(th[0])],method='Nelder-Mead').x[0]
        def loss(p): return np.sum((stats.norm.sf(th-0.5,p[0],abs(p[1])+.5)-mid)**2)
        o=optimize.minimize(loss,[float(np.interp(.5,mid[::-1],th[::-1])),3.5],method='Nelder-Mead'); return o.x[0]
    def sf(par):
        mu,lr=par; rr=math.exp(lr); q=rr/(rr+mu); return stats.nbinom.sf(th-1,rr,q)
    def loss(par):
        if par[0]<=.1: return 1e9
        f=np.clip(sf(par),1e-4,1-1e-4); return np.sum((np.log(f/(1-f))-np.log(mid/(1-mid)))**2)
    mu0=float(np.interp(.5,mid[::-1],th[::-1]))
    return min((optimize.minimize(loss,[max(mu0,.5),lr],method='Nelder-Mead') for lr in (1.5,3.0)),key=lambda o:o.fun).x[0]
P={}
for (ev,nm,kind),rs in lad.items():
    if len(rs)<2 and kind!='OUTS': continue
    P.setdefault((ev,nm),{})[kind]=dict(mean=ladder_mean(rs,kind) if rs else None,rungs=sorted(rs,key=lambda r:r['strike']))
SS={}
for (ev,nm) in P:
    pid=pp.get(nz(nm))
    if pid: SS[(ev,nm)]=season_starts(pid)
# ---------- 3. Action Network best NY book prices for K / outs ----------
BOOKS={'1548':'DK','1006':'FD','1005':'CZR','972':'BetRivers','2789':'Fanatics','4621':'theScore'}
AT={'core_bet_type_37_strikeouts':'K','core_bet_type_42_pitching_outs':'OUTS','core_bet_type_72_hits_allowed':'HA','core_bet_type_76_walks':'BB'}
BK=collections.defaultdict(dict)
for d in dates:
    x=g(f"https://api.actionnetwork.com/web/v2/scoreboard/mlb/markets?bookIds={','.join(BOOKS)}&customPickTypes={','.join(AT)}&date={d.strftime('%Y%m%d')}")
    pl={p['id']:nz(p['full_name']) for p in x.get('players',[])}
    for bid,ev in (x.get('markets') or {}).items():
        if bid not in BOOKS: continue
        for typ,outs in ev.get('event',{}).items():
            if typ not in AT: continue
            for o in outs:
                nm=pl.get(o.get('player_id')); v=o.get('value'); od=o.get('odds'); sd=o.get('side')
                if not nm or v is None or od is None or sd not in('over','under') or not 100<=abs(od)<=500: continue
                k=(nm,AT[typ],float(v),sd); 
                if od>BK[k].get('odds',-9999): BK[k]=dict(odds=od,book=BOOKS[bid])
am=lambda p: "—" if (p is None or p<=0.001 or p>=0.999) else (f"{-100*p/(1-p):+.0f}" if p>=.5 else f"+{100*(1-p)/p:.0f}")
def best_book(nm,kind,line,side):
    b=BK.get((nz(nm),kind,line,side))
    return f"{b['book']} {b['odds']:+d}" if b else '-'
TEAM={'ARI':'Arizona Diamondbacks','ATL':'Atlanta Braves','BAL':'Baltimore Orioles','BOS':'Boston Red Sox','CHC':'Chicago Cubs','CWS':'Chicago White Sox',
 'CIN':'Cincinnati Reds','CLE':'Cleveland Guardians','COL':'Colorado Rockies','DET':'Detroit Tigers','HOU':'Houston Astros','KC':'Kansas City Royals',
 'LAA':'Los Angeles Angels','LAD':'Los Angeles Dodgers','MIA':'Miami Marlins','MIL':'Milwaukee Brewers','MIN':'Minnesota Twins','NYM':'New York Mets',
 'NYY':'New York Yankees','ATH':'Athletics','OAK':'Athletics','PHI':'Philadelphia Phillies','PIT':'Pittsburgh Pirates','SD':'San Diego Padres','SF':'San Francisco Giants',
 'SEA':'Seattle Mariners','STL':'St. Louis Cardinals','TB':'Tampa Bay Rays','TEX':'Texas Rangers','TOR':'Toronto Blue Jays','WSH':'Washington Nationals'}
# ---------- 3b. Pinnacle (public guest API used by pinnacle.com; read-only) ----------
PA="https://guest.api.arcadia.pinnacle.com/0.1"
PSTAT={'Total Strikeouts':'K','Total Pitching Outs':'OUTS','Total Hits Allowed':'HA','Total Earned Runs':'ER','Total Walks Allowed':'BB',
       'Total Bases':'TB','Total Home Runs':'HR','Total Hits':'H'}
def devig(a,b):
    ia=100/(a+100) if a>0 else -a/(-a+100); ib=100/(b+100) if b>0 else -b/(-b+100)
    lo,hi=0.5,3.0
    for _ in range(60):
        k=(lo+hi)/2
        if ia**k+ib**k>1: lo=k
        else: hi=k
    return ia**k   # power devig, probability of side a
PIN={}; PINRFI={}; PLOG=[]
try:
    pm=g(f"{PA}/leagues/246/matchups?brandId=0") or []; pk=g(f"{PA}/leagues/246/markets/straight") or []
    km=collections.defaultdict(list)
    for k in pk: km[k['matchupId']].append(k)
    for m in pm:
        if m.get('type')=='special' and (m.get('special') or {}).get('category')=='Player Props':
            d=m['special']['description']; stat=next((v for k,v in PSTAT.items() if d.endswith(k)),None)
            if not stat: continue
            nm=nz(d[:-len(next(k for k in PSTAT if d.endswith(k)))].strip()); side={p['id']:p['name'].lower() for p in m['participants']}
            for k in km[m['id']]:
                pr={side.get(x['participantId']):x for x in k['prices']}
                if 'over' in pr and 'under' in pr:
                    po=devig(pr['over']['price'],pr['under']['price']); line=pr['over']['points']
                    lim=next((l['amount'] for l in k.get('limits') or [] if l['type']=='maxRiskStake'),None)
                    PIN[(nm,stat,float(line))]=dict(over=po,o=pr['over']['price'],u=pr['under']['price'],limit=lim)
                    PLOG.append(dict(ts=now.isoformat(),name=nm,stat=stat,line=line,over=pr['over']['price'],under=pr['under']['price'],limit=lim,start=m.get('startTime')))
        elif m.get('type')=='matchup' and len(m.get('participants',[]))==2 and 'Runs' not in m['participants'][0]['name']:
            hm=next((p['name'] for p in m['participants'] if p.get('alignment')=='home'),None)
            for k in km[m['id']]:
                if k['key']=='s;3;ou;0.5':
                    pr={x['designation']:x['price'] for x in k['prices']}
                    PINRFI[(nz(hm),m['startTime'][:13])]=dict(yrfi=devig(pr['over'],pr['under']),o=pr['over'],u=pr['under'])
                    PLOG.append(dict(ts=now.isoformat(),name=hm,stat='RFI',line=0.5,over=pr['over'],under=pr['under'],start=m['startTime']))
except Exception as e: print('pinnacle fetch failed',e)
print('pinnacle props',len(PIN),'rfi',len(PINRFI))
with open(os.path.join(HERE,'pinnacle_log.jsonl'),'a') as f:
    for x in PLOG: f.write(json.dumps(x)+'\n')
def pin_fair(nm,kind,line,side):
    p=PIN.get((nz(nm),kind,float(line)))
    if not p: return '-'
    q=p['over'] if side=='over' else 1-p['over']
    return f"Pinnacle {side[0]}{line} {p['o'] if side=='over' else p['u']:+d} (fair {100*q:.1f}%)"
# ---------- 4. triggers ----------
PSEASON=any(d.month>=10 for d in dates)   # 10/10: K unders went 6-8 on all 2026 PS starts (n 14, -8c); paper in October pending Fable

TR=[]
def _first_pitch_utc(ev):
    """Kalshi game code (26OCT071600CLECWS, ET) -> first pitch in UTC; None for non-Kalshi events (AWAY@HOME)."""
    m=re.match(r'^(\d\d)([A-Z]{3})(\d\d)(\d\d)(\d\d)',str(ev or '').split('-',1)[-1])
    if not m or m.group(2) not in MON: return None
    t=dt.datetime(2000+int(m.group(1)),MON.index(m.group(2))+1,int(m.group(3)),int(m.group(4)),int(m.group(5)),tzinfo=dt.timezone.utc)+dt.timedelta(hours=4)
    mf=_mlb_fp(ev)
    return mf if mf is not None else t   # MLB time authoritative (Bartolo 10/16)
_RM_CACHE={}
def _rematch(ev,nm):
    """True when this starter already started against the same opponent earlier in this postseason series (Fable 10/24 rematch rows)."""
    try:
        code=str(ev).split('-',1)[-1].split('-')[0]; m=re.match(r'^(\d\d)([A-Z]{3})(\d\d)\d{4}([A-Z]+?)(G\d)?$',code)
        if not m: return False
        d=dt.date(2000+int(m.group(1)),MON.index(m.group(2))+1,int(m.group(3))); t=m.group(4)
        key=(str(d),t)
        if key not in _RM_CACHE:
            starters=set()
            sch=g(f"{MLB}/schedule?sportId=1&startDate={d-dt.timedelta(days=12)}&endDate={d-dt.timedelta(days=1)}&gameType=F,D,L,W")
            for dd in sch.get('dates',[]):
                for gm in dd['games']:
                    if gm.get('status',{}).get('abstractGameState')!='Final': continue
                    ab=set(_TN.get(x,x) for x in (gm['teams']['away']['team'].get('abbreviation',''),gm['teams']['home']['team'].get('abbreviation','')))
                    pair=None
                    for i in range(2,len(t)-1):
                        if {_TN.get(t[:i],t[:i]),_TN.get(t[i:],t[i:])}==ab: pair=True
                    if not pair: continue
                    bx=g(f"{MLB}/game/{gm['gamePk']}/boxscore")
                    for sd in ('away','home'):
                        ps=bx['teams'][sd].get('pitchers') or []
                        if ps: starters.add(nz(bx['teams'][sd]['players'][f"ID{ps[0]}"]['person']['fullName']))
            _RM_CACHE[key]=starters
        return nz(nm) in _RM_CACHE[key]
    except Exception: return False
SKIPPED_LIVE=0
def add(tier,rule,ev,what,side,price,fair,note,ticker=None):
    global SKIPPED_LIVE
    fp=_first_pitch_utc(ev)
    if fp is not None and now>=fp: SKIPPED_LIVE+=1; return   # game already started: in-game prices are never pregame signals
    rd=lambda x: round(float(x),3) if x is not None else None
    TR.append(dict(ts=now.isoformat(),tier=tier,rule=rule,event=ev,what=what,side=side,price=rd(price),fair=rd(fair),note=note,ticker=ticker))
def nearest50(rs): return min(rs,key=lambda r:abs(r['mid']-.5))
for (ev,nm),D in P.items():
    s=SS.get((ev,nm))
    if not s: continue
    K=D.get('K'); O=D.get('OUTS')
    small=' small sample' if s['gs']<8 else ''
    if PSEASON and K and K['mean'] is not None:
        # Fable 10/24: OCTOBER K UNDER (plain) replaces the K-LENGTH / K-SEASON-ANCHOR PS paper rows. Month-wide (9/29-10/23, 448 K rungs, 33 games)
        # every K rung settled under its mid (-2.3 overall, 7+ -6.1; NO after fee +0.3 to +4.0 by rung; t -0.6, not significant). Mechanism: October
        # hooks on baserunners, not pitch counts. Paper, no conditioning, graded by rung. The outs/season deviation is shown as information only.
        r=nearest50(K['rungs']); line=r['strike']; dev=(O['mean']-s['outs_gs']) if (O and O['mean'] is not None) else None
        _rm=_rematch(ev,nm)
        # Fable 10/25: MANAGER LEASH K UNDER (paper) replaces OCTOBER K UNDER (plain), which is retired to DEAD.md as superseded (-2.3 pts, t -0.6, 448 rungs).
        # 2026 PS 9/29-10/23 K rungs by the starter's manager: short-leash managers (mean PS BF < 18.5: Murphy, Vogt, Counsell, Cora) -11.9 pts vs mid,
        # 20 starter-games, clustered t -2.1; long-leash (>= 20) +5.9. Excluding Murphy the short group is -4.3 (11 games, t -0.5): in-sample this is largely
        # a Murphy row. Promotion bar (pre-registered): 10 short-leash starter-games from WS G3 on, rung nearest 50 at the mid, positive after fee, and the
        # short-leash set excluding Murphy also negative vs mid. First fills are at the Kalshi mid only. Offset = half the in-sample residual.
        _tier=leash(PTEAM.get(nz(nm))); _mg=(MGR.get(PTEAM.get(nz(nm))) or {})
        if _tier=='short':
            add(4,'MANAGER LEASH K UNDER (paper)',ev,f"{nm} K u{line}",'NO',round(1-r['mid'],3),round(1-r['mid']+K_('mgr_leash_k_offset',0.04),3),
                f"paper at the mid {1-r['mid']:.3f}; {_mg.get('manager')} PS starters avg {_mg.get('mean_bf')} BF (n {_mg.get('n')}, short leash); K mkt {K['mean']:.2f} vs season {s['k_gs']:.2f}"+(f"; outs mkt {O['mean']:.1f} vs season {s['outs_gs']:.1f} ({dev:+.1f})" if dev is not None else "")+f"{small}; book u{line}: {best_book(nm,'K',line,'under')}; {pin_fair(nm,'K',line,'under')}"+("; REMATCH: second start vs this lineup in the series" if _rm else ""),r['ticker'])
        elif _tier is None:
            add(4,'MANAGER LEASH (no tier, info)',ev,f"{nm} K u{line}",'NO',round(1-r['mid'],3),round(1-r['mid'],3),f"INFO ONLY, not a fire: {PTEAM.get(nz(nm))} manager {_mg.get('manager','unknown')} has {_mg.get('n',0)} PS starts since 2021 (tier needs 8); K mkt {K['mean']:.2f} vs season {s['k_gs']:.2f}; no rule fires",r['ticker'])
        if _rm:
            # Fable 10/24 rematch battery (489 WS/LCS starters 1969-2026 with two starts vs the same lineup): second start -0.45 K (t -3.2), -1.0 outs (t -3.1),
            # -4.4 pitches, K per batter -1.2 pts; hits per batter +1.4 pts but hits-allowed count flat; walks/ER/HR unchanged in the modern era.
            add(4,'REMATCH K UNDER (paper)',ev,f"{nm} K u{line}",'NO',round(1-r['mid'],3),round(1-r['mid']+K_('rematch_k_under_offset',0.04),3),
                f"second start vs this lineup in the series; fair = K ladder mean - 0.4 K (about +{100*K_('rematch_k_under_offset',0.04):.0f} pts at the central rung); paper; same mechanism as REMATCH OUTS UNDER, log as ONE position if both fire",r['ticker'])
            if O and O.get('rungs'):
                ro=nearest50(O['rungs'])
                add(4,'REMATCH OUTS UNDER (paper)',ev,f"{nm} outs u{ro['strike']}",'NO',round(1-ro['mid'],3),round(1-ro['mid']+K_('rematch_outs_under_offset',0.05),3),
                    f"second start vs this lineup in the series; fair = outs mean - 1.0 (about +{100*K_('rematch_outs_under_offset',0.05):.0f} pts at the central rung); most likely already in the October leash, grade vs the Kalshi outs ladder; paper",ro['ticker'])
    if O and O['mean'] is not None and not PSEASON:
        dev=O['mean']-s['outs_gs']
        if K and abs(dev)>=2:
            r=nearest50(K['rungs']); line=r['strike']
            if dev<=-2:
                add(1,'K-LENGTH UNDER',ev,f"{nm} K u{line}",'NO',round(1-r['bid'],2),round(1-r['mid'],3),
                    f"outs mkt {O['mean']:.1f} vs season {s['outs_gs']:.1f} ({dev:+.1f}); L5 outs {s['l5_outs']:.1f}{small}; book u{line}: {best_book(nm,'K',line,'under')}; {pin_fair(nm,'K',line,'under')}",r['ticker'])
            else:
                add(2,'K-LENGTH OVER',ev,f"{nm} K o{line}",'YES',round(r['ask'],2),round(r['mid'],3),
                    f"outs mkt {O['mean']:.1f} vs season {s['outs_gs']:.1f} ({dev:+.1f}){small}; book o{line}: {best_book(nm,'K',line,'over')}; {pin_fair(nm,'K',line,'over')}",r['ticker'])
    if K and K['mean'] is not None and not PSEASON:
        kd=K['mean']-s['k_gs']; r=nearest50(K['rungs']); line=r['strike']
        if kd<=-1:
            add(1,'K-SEASON-ANCHOR UNDER',ev,f"{nm} K u{line}",'NO',round(1-r['bid'],2),round(1-r['mid'],3),
                f"K mkt {K['mean']:.2f} vs season {s['k_gs']:.2f} ({kd:+.2f}){small}; same bet as K-LENGTH if both fire; book: {best_book(nm,'K',line,'under')}; {pin_fair(nm,'K',line,'under')}",r['ticker'])
        if kd>=0.5 and O and O.get('rungs'):
            ro=nearest50(O['rungs'])
            add(2,'DEEP-SPOT OVERS',ev,f"{nm} K o{line} / outs o{ro['strike']}",'YES',round(r['ask'],2),round(r['mid'],3),
                f"K mkt {K['mean']:.2f} vs season {s['k_gs']:.2f} ({kd:+.2f}); one position, not two{small}",r['ticker'])
# YRFI curve
tot=collections.defaultdict(list); rfi={}
for r in R:
    if r['series']=='KXMLBTOTAL' and r['mid'] is not None: tot[r['event'].split('-',1)[1]].append(r)
    if r['series']=='KXMLBRFI': rfi[r['event'].split('-',1)[1]]=r
for code,rs in tot.items():
    rs=sorted(rs,key=lambda r:r['strike']); T=None
    for a,b in zip(rs,rs[1:]):
        if a['mid']>=.5>=b['mid']: T=a['strike']+(a['mid']-.5)/(a['mid']-b['mid']+1e-9)*(b['strike']-a['strike'])
    x=rfi.get(code)
    if T is None or not x or not x['bid']: continue
    cur=1-1/(1+math.exp(-(1.92-0.229*T))); octv=1-1/(1+math.exp(-(1.92-0.229*T-0.15)))
    e=cur-x['ask']-fee(x['ask']); eo=octv-x['ask']-fee(x['ask'])
    tier=1 if e>=.02 else (3 if eo>=.02 else None)
    nofl=x['fn']/(x['fy']+x['fn']) if x['fy']+x['fn'] else 0
    line=f"Kalshi total {T:.2f}; YRFI curve {cur:.3f} (Oct-adj {octv:.3f}); ask {x['ask']:.2f}; edge {100*e:+.1f} (Oct {100*eo:+.1f}); taker $ {100*nofl:.0f}% NRFI (normal is 74%)"
    pr=None
    try:
        hh,mm=int(code[7:9]),int(code[9:11]); d0=codes[code[:7]]
        utc=(dt.datetime(d0.year,d0.month,d0.day,hh,mm)+dt.timedelta(hours=4)).strftime('%Y-%m-%dT%H')
        cand=[v for (h,t),v in PINRFI.items() if t==utc and nz(TEAM.get(code[-3:] if code[-3:] in TEAM else code[-2:],''))==h]
        pr=cand[0] if cand else None
    except Exception: pass
    if pr:
        pe=pr['yrfi']-x['ask']-fee(x['ask'])
        line+=f"; Pinnacle YRFI {pr['o']:+d} / NRFI {pr['u']:+d} (fair YRFI {pr['yrfi']:.3f}, Kalshi edge vs Pinnacle {100*pe:+.1f})"
    if tier: add(tier,'YRFI CURVE' if tier==1 else 'YRFI CURVE (Oct-adj only)',x['event'],f"{code} YRFI",'YES',x['ask'],round(cur,3),line,x['ticker'])
    else: add(4,'RFI INFO',x['event'],f"{code} RFI",'-',x['ask'],round(cur,3),line,x['ticker'])
# F5 overs (Fable rule, OCTOBER_RULES row 21): F5 mean = 0.573 x Kalshi full-game fair total, negative binomial var/mean 2.0; YES only, edge >= +2 after fee
f5=collections.defaultdict(list)
for r in R:
    if r['series']=='KXMLBF5TOTAL' and r['bid'] and r['ask']<1: f5[r['event'].split('-',1)[1]].append(r)
for code,rs in tot.items():
    rs=sorted(rs,key=lambda r:r['strike']); T=None
    for a,b in zip(rs,rs[1:]):
        if a['mid']>=.5>=b['mid']: T=a['strike']+(a['mid']-.5)/(a['mid']-b['mid']+1e-9)*(b['strike']-a['strike'])
    if T is None: continue
    mu=K_('f5_share_of_full_game',0.573)*T
    for x in sorted(f5.get(code,[]),key=lambda r:r['strike']):
        p=float(stats.nbinom.sf(math.floor(x['strike']),mu,0.5))   # P(F5 runs >= strike+0.5), r=mu, p=.5 gives var=2*mean
        e=p-x['ask']-fee(x['ask'])
        # F5 share (Bartolo 10/14 dig): Kalshi's own F5 curve / full-game curve. RS Aug-Sep, 634 games: share >= .545 (top quartile) -> F5 central rungs
        # settled +9.1 over the mid (YES +7.4 after fee; Aug +9.6 / Sep +6.1); the other three quartiles ~0. The F5 market shrinks toward a fixed share.
        _F=None; _rs=sorted(f5.get(code,[]),key=lambda r:r['strike'])
        for a_,b_ in zip(_rs,_rs[1:]):
            if a_['mid'] is not None and b_['mid'] is not None and a_['mid']>=.5>=b_['mid']: _F=a_['strike']+(a_['mid']-.5)/(a_['mid']-b_['mid']+1e-9)*(b_['strike']-a_['strike'])
        share=(_F/T) if _F else None; stag=f"; F5 share {share:.3f}"+(" (top quartile: +7.4 after fee in RS; Fable 10/14: tag only, sizing unchanged until 100 live fills graded by quartile)" if share>=K_('f5_share_top_quartile_cut',0.545) else " (below .545: RS edge ~0 outside the top quartile)") if share else ""
        if e>=.02 and PSEASON: add(4,'F5 OVER (suspended for the postseason, Fable 10/24)',x['event'],f"{code} F5 o{x['strike']}",'YES',x['ask'],round(p,3),f"would have fired at {100*e:+.1f}; October F5 3.5 rung settled -10.9 vs mid (35 games) and the 2016-25 prior runs under; RS rule intact for April",x['ticker'])
        elif e>=.02: add(1,'F5 OVER',x['event'],f"{code} F5 o{x['strike']}",'YES',x['ask'],round(p,3),f"Kalshi full-game fair total {T:.2f} -> F5 mean {mu:.2f}; model {p:.3f} vs ask {x['ask']:.2f}; edge {100*e:+.1f} after fee (backtest +39% on 49, Aug +53 / Sep +32); all F5 rungs in one game = ONE position, take the best edge"+stag,x['ticker'])
        elif share and share>=K_('f5_share_top_quartile_cut',0.545) and 0.35<=x['mid']<=0.65 and not any(d.month==10 for d in dates):
            add(4,'F5 OVER: high F5 share (paper)',x['event'],f"{code} F5 o{x['strike']}",'YES',round(x['mid'],3),round(x['mid']+0.07,3),f"F5 share {share:.3f} (Kalshi F5 {_F:.2f} / full game {T:.2f}); RS top-quartile share games settled +9.1 over the mid on central F5 rungs, both months; model edge only {100*e:+.1f} so paper; regular season only (October F5 prior points the other way)",x['ticker'])
# DAY GAME AFTER A NIGHT GAME (Bartolo 10/14 dig, paper): RS Aug-Sep Kalshi, hitters in a day game (local start <= 14:30) whose team played a night game
# (local start >= 18:00) the day before: TB 2+ settled -3.4 (Aug) / -3.5 (Sep) vs the mid, NO +1.8 / +1.9 after fee (n 764 / 814); hits 1+ Sep only.
# Catchers: hits 1+ -7.8, TB 2+ -7.1 vs mid (n 124, NO +6 after fee). Paper: log, catchers flagged first.
# Fable 10/14: it is the results, not the mids (listed hitters -4.2 TB 2+ vs own rate; mid -0.6 vs own). Paper at 150 graded rows, grade by month.
# Caution: the hitters in a day-after-night lineup are the ones the manager chose to play tired; that selection is part of the effect and may not carry to 2027.
# Fable team-level recheck 10/14 (october/rs_dan_perteam_2024_26.pkl, per team, local time, 2024-26 RS, 2,635 team-games): team runs -0.07 (se .06),
# hits -0.08 (se .07) vs own average: no team-level effect on a sample 11x the Kalshi window. Prior: the hitter-level result fades. Paper at 150 rows, by month.

# Fable 10/14: it is the results, not the mids (listed hitters -4.2 TB 2+ vs own rate; mid -0.6 vs own). Paper at 150 graded rows, grade by month.
# Caution: the hitters in a day-after-night lineup are the ones the manager chose to play tired; that selection is part of the effect and may not carry to 2027.
# Promotion needs the listed-vs-unlisted team TB check (Kalshi lists ~93% of starters in these games, so the split is thin: listed -5.1 pts n 1,439, unlisted +0.9 n 101; team TB -0.68 se .42, team runs -0.28 se .20 vs own averages).
_TZ={**{k:-4 for k in 'BAL BOS NYY TB TOR ATL MIA NYM PHI WSH CIN CLE DET PIT'.split()},**{k:-5 for k in 'CWS KC MIN HOU TEX CHC MIL STL'.split()},'COL':-6,'AZ':-7,**{k:-7 for k in 'LAA ATH SEA LAD SD SF'.split()}}
try:
    _loc={}   # (date, team abbr) -> local start hour
    _cpos={}  # (date, team abbr, nz name) -> position
    for d in sorted({dd for d0 in dates for dd in (d0-dt.timedelta(days=1),d0)}):
        for dd in g(f"{MLB}/schedule?sportId=1&date={d}&hydrate=team,lineups").get('dates',[]):
            for gm in dd['games']:
                hab=gm['teams']['home']['team'].get('abbreviation'); aab=gm['teams']['away']['team'].get('abbreviation')
                if not hab or not aab or not gm.get('gameDate'): continue
                t=dt.datetime.fromisoformat(gm['gameDate'].replace('Z','+00:00'))+dt.timedelta(hours=_TZ.get(hab,-4)); hr=t.hour+t.minute/60
                _loc[(str(d),hab)]=hr; _loc[(str(d),aab)]=hr
                for sd_,ab in (('away',aab),('home',hab)):
                    for p in (gm.get('lineups') or {}).get(sd_+'Players',[]): _cpos[(str(d),ab,nz(p['fullName']))]=(p.get('primaryPosition') or {}).get('abbreviation')
    for r in R:
        if r['mid'] is None or r['ask']-r['bid']>0.05 or (r['series'],r['strike']) not in (('KXMLBTB',1.5),('KXMLBHIT',0.5)): continue
        code=r['event'].split('-',1)[1]; d0=codes.get(code[:7]); pl=r['ticker'].split('-')[2]
        if not d0: continue
        team=next((ab for ab in _TZ if pl.startswith(ab) and (code[11:].startswith(ab) or code.endswith(ab))),None)
        if not team: continue
        today=_loc.get((str(d0),team)); yest=_loc.get((str(d0-dt.timedelta(days=1)),team))
        if today is None or yest is None or today>K_('day_after_night_day_start_max_local',14.5) or yest<K_('day_after_night_night_start_min_local',18.0): continue
        pos_=_cpos.get((str(d0),team,nz(pname(r)))); isc=pos_=='C'
        if r['series']=='KXMLBHIT' and not isc: continue
        eff=K_('day_after_night_offset_catcher_hits',0.06) if isc else K_('day_after_night_offset_tb2',0.03)
        add(4,'DAY-AFTER-NIGHT UNDER (paper)',r['event'],r['title'],'NO',round(1-r['mid'],3),round(1-r['mid']+eff,3),f"day game ({today:.1f} local) after a night game ({yest:.1f} local yesterday); "+("CATCHER: RS hits/TB 2+ settled -7 to -8 vs mid (n 124)" if isc else "RS TB 2+ settled -3.4/-3.5 vs mid in Aug/Sep (n ~1,600)")+f"; NO at the mid, edge {100*(eff-fee(1-r['mid'])):+.1f} after fee; paper",r['ticker'])
except Exception as _e: print('day-after-night block skipped:',_e)
# OCTOBER GAME-MARKET PAPER ROWS (Bartolo 10/14, FABLE_REPLY_other_markets): priors from 351 PS games 2016-25 (linescores) vs the 2026 PS Kalshi mids (29 games).
#  YRFI: PS 1st-inning scoring .533 (RS .505; every year .45-.68); RS Kalshi RFI mid .481 settled .502; PS mids .434, settled .483. Already in the live YRFI curve (October lift).
#  F5 total: PS P(F5 >= 5) .430 (RS .511); PS Kalshi mid for 5+ .512, settled .448. The F5 market sits at RS level while the full-game market is below the
#   PS norm. NO on 5+/6+, fair from the existing .573 x full-game-total negative binomial when it is >= 3 pts under the mid.
#  F7 tie: PS .083 (RS .109); PS mid .128, settled .034; RS mid .115 settled .096. NO, fair = 1 - mid + 3.
#  Extras: PS .080 vs mid .102: +1.5 after fee, too thin to list. All paper (Tier 4): log and grade, Fable rules on promotion.
if any(d.month==10 for d in dates):
    # (YRFI paper row removed 10/14: the live YRFI curve already applies the October lift, -0.15 on the NRFI logit, about +3.5 pts YRFI; same thing.)
    for code,rs in tot.items():
        rs=sorted(rs,key=lambda r:r['strike']); T=None
        for a,b in zip(rs,rs[1:]):
            if a['mid']>=.5>=b['mid']: T=a['strike']+(a['mid']-.5)/(a['mid']-b['mid']+1e-9)*(b['strike']-a['strike'])
        if T is None: continue
        mu=K_('f5_share_of_full_game',0.573)*T
        for x in sorted(f5.get(code,[]),key=lambda r:r['strike']):
            if x['strike'] not in (4.5,5.5) or x['mid'] is None or x['ask']-x['bid']>0.05: continue
            p_=float(stats.nbinom.sf(math.floor(x['strike']),mu,0.5))
            if x['mid']-p_>=K_('october_f5_under_min_gap',0.03):
                e=(x['mid']-p_)-fee(1-x['mid'])
                add(4,'OCTOBER F5 UNDER (paper)',x['event'],f"{code} F5 u{x['strike']}",'NO',round(1-x['mid'],3),round(1-p_,3),f"limit NO at the mid {1-x['mid']:.3f}; full-game fair total {T:.2f} -> F5 mean {mu:.2f}, P(over) {p_:.3f} vs mid {x['mid']:.3f}; PS F5 >= 5 runs .430 (2016-25) vs the market's .51; edge {100*e:+.1f} after fee; one per game",x['ticker'])
    for r in R:
        if r['series']=='KXMLBF7' and r['ticker'].endswith('-TIE') and r['mid'] is not None and r['bid'] and r['ask']-r['bid']<=0.05:
            e=K_('october_f7_tie_no_offset',0.03)-fee(1-r['mid'])
            add(3,'OCTOBER F7 TIE NO (lean, Kalshi only)',r['event'],r['title'],'NO',round(1-r['mid'],3),round(1-r['mid']+K_('october_f7_tie_no_offset',0.03),3),f"limit NO at the mid {1-r['mid']:.3f}; PS first-7 tie rate .083 (2016-25) vs the market's ~.12; October 2026: 1 tie in 34 games, NO +8.3 after fee; edge {100*e:+.1f} after fee; 0.05u, Kalshi only (Fable 10/24); back to paper the first time it runs negative over 20 games",r['ticker'])
        if r['series']=='KXMLBEXTRAS' and r['mid'] is not None and r['bid'] and r['ask']-r['bid']<=0.05:
            e=K_('october_extras_no_offset',0.02)-fee(1-r['mid'])
            add(3,'OCTOBER EXTRAS NO (lean, Kalshi only)',r['event'],r['title'],'NO',round(1-r['mid'],3),round(1-r['mid']+K_('october_extras_no_offset',0.02),3),f"limit NO at the mid {1-r['mid']:.3f}; PS extra-innings rate .080 (2016-25) vs the market's ~.10; October 2026: 1 in 34 games, NO +6.0 after fee; edge {100*e:+.1f} after fee; 0.05u, Kalshi only (Fable 10/24); back to paper the first time it runs negative over 20 games",r['ticker'])
# big outs trades (lead) + watch items
for r in R:
    for b in r['big']:
        if r['series']=='KXMLBOUTS':
            moved=abs((r['mid'] or 0)-b['px'])
            add(2 if moved<=.02 else 3,'BIG OUTS TRADE',r['event'],r['title'],b['side'],b['px'],r['mid'],f"${b['usd']:,} {b['side']} at {b['px']:.2f} ({b['ts']} UTC); now mid {r['mid']}; {'price within 2c, followable' if moved<=.02 else 'price already moved'}",r['ticker'])

    nb=[b for b in r['big_all']]
    if nb and r['series']!='KXMLBOUTS' and r['series'] in PSER or (nb and r['series']=='KXMLBRFI'):
        y=sum(b['usd'] for b in nb if b['side']=='YES'); n=sum(b['usd'] for b in nb if b['side']=='NO')
        add(4,'BIG TRADES (no backtested edge)',r['event'],r['title'],'YES' if y>n else 'NO',r['mid'],None,f"{len(nb)} prints $1k+ since listing: YES ${y:,} / NO ${n:,}" + ("; RFI NO size is normal retail flow (74% of RFI money is NRFI, YRFI realizes +2 pts over price)" if r['series']=='KXMLBRFI' else ''),r['ticker'])
    if r['mid'] is None: continue
    if r['prev_mid'] is not None and abs(r['mid']-r['prev_mid'])>=MOVE:
        add(4,'PRICE MOVE',r['event'],r['title'],'-',r['mid'],r['prev_mid'],f"{r['prev_mid']:.3f} -> {r['mid']:.3f} since last scan; new taker $ YES {r['ny']:.0f} / NO {r['nn']:.0f}" + ("; 12+ pt jumps partly reverse (limit fade only)" if abs(r['mid']-r['prev_mid'])>=.12 else ''),r['ticker'])
    a,b=r['dy3'],r['dn3']
    # Prop books on Kalshi are NO-heavy by default (market makers rest NO: 50-100% of prop rungs are 3x+ NO-heavy).
    # So only the unusual direction is flagged on props: YES-heavy, or NO-heavy at 10x+. Game markets: both ways at 3x.
    if .2<=r['mid']<=.8 and max(a,b)>=MINDEP:
        if r['series'] in PSER or r['series'] in HSER: hit=('YES' if a>=IMB*max(b,1) else None) or ('NO' if b>=10*max(a,1) and r['series'] in PSER else None)
        else: hit=('YES' if a>=IMB*max(b,1) else ('NO' if b>=IMB*max(a,1) else None))
        if hit: add(4,'DEPTH IMBALANCE (ungraded)',r['event'],r['title'],hit,round(r['mid'],3),None,f"resting within 3c: YES bids ${a:,.0f} vs NO bids ${b:,.0f}; heavier bidders {hit}; logged for grading",r['ticker'])
# velocity decline (Fable paper rule 10/6): last-3-start four-seam velo >= 0.5 mph under season-to-date -> K NO on main rung,
# fair YES = ladder mid - 4 pts, floor +2 after fee. Paper until 150 logged starts. Source: Baseball Savant (public CSV).
import csv as _csv, io as _io
def ff_trend(pid):
    try:
        u=("https://baseballsavant.mlb.com/statcast_search/csv?all=true&player_type=pitcher&pitchers_lookup%5B%5D="+str(pid)+
           "&hfSea=2026%7C&hfPT=FF%7C&hfGT=R%7CF%7CD%7CL%7CW%7C&type=details")
        txt=urllib.request.urlopen(urllib.request.Request(u,headers={'User-Agent':'Mozilla/5.0'}),timeout=90).read().decode('utf-8-sig')
        G=collections.defaultdict(list)
        for row in _csv.DictReader(_io.StringIO(txt)):
            try: G[row['game_date']].append(float(row['release_speed']))
            except Exception: pass
        gm=[(d,sum(v)/len(v)) for d,v in sorted(G.items()) if len(v)>=15]
        if len(gm)<6: return None
        seas=sum(v for _,v in gm)/len(gm); l3=sum(v for _,v in gm[-3:])/3
        return dict(seas=seas,l3=l3,d3=l3-seas,last=gm[-1][1]-seas,n=len(gm),lastdate=gm[-1][0])
    except Exception: return None
for (ev,nm),D in P.items():
    K=D.get('K'); pid=pp.get(nz(nm))
    if not K or not pid: continue
    v=ff_trend(pid)
    if not v: continue
    r=nearest50(K['rungs']); line=r['strike']
    nofair=1-(r['mid']-0.04); cost=1-r['bid']; e=nofair-cost-fee(cost)
    note=f"four-seam last 3 {v['l3']:.1f} vs season {v['seas']:.1f} ({v['d3']:+.2f} mph; last start {v['last']:+.2f}); fair NO {nofair:.3f} (mid - 4 pts) vs cost {cost:.2f}, edge {100*e:+.1f}; book u{line}: {best_book(nm,'K',line,'under')}; {pin_fair(nm,'K',line,'under')}"
    if v['d3']<=-0.5 and e>=0.02:
        add(2,'VELO-DECLINE K UNDER (paper)',ev,f"{nm} K u{line}",'NO',round(cost,2),round(1-r['mid'],3),note+"; Fable paper rule (101 starts, +16.8% per start, all 3 months positive); stake rule after 150 logged",r['ticker'])
    elif v['d3']<=-0.5:
        add(4,'VELO-DECLINE (price too short)',ev,f"{nm} K u{line}",'NO',round(cost,2),round(1-r['mid'],3),note,r['ticker'])
# walks over lead (Kalshi walks 2+ rungs: overs hit 4 pts above mid in Aug and Sep, n 597; spread eats it at the touch)
for (ev,nm),D in P.items():
    W=D.get('BB')
    if not W: continue
    r=nearest50(W['rungs']); line=r['strike']; s_=SS.get((ev,nm)) or {}; bbp=s_.get('bb_pct')
    hi=bbp is not None and bbp>=0.085
    _bbtxt=("bet only at or better than Kalshi mid %.3f + 4 pts = fair about %.3f" % (r['mid'],min(r['mid']+.04,.99))) if hi else ("no edge for low-BB%% pitchers (overs ran 0.8 pts BELOW mid); fair = Kalshi mid %.3f" % r['mid'])
    add(3 if hi else 4,'WALKS OVER (lead)' if hi else 'WALKS OVER (info: low-BB% pitcher)',ev,f"{nm} walks o{line}",'YES',round(r['ask'],2),round(r['mid'],3),
        (f"season BB% {100*bbp:.1f}" if bbp is not None else "season BB% n/a") +
        f"; edge concentrates in BB% >= 8.5 (market prices walks too flat across pitchers); {_bbtxt}; Kalshi {r['bid']:.2f}/{r['ask']:.2f}; book o{line}: {best_book(nm,'BB',line,'over')}; {pin_fair(nm,'BB',line,'over')}",r['ticker'])
# Hitter-vs-SP score (Bartolo 10/10): the market under-weights the opposing starter's K% (and recent CSW), and slightly under-weights
# a hitter's recent quality of contact (L10 xwOBA vs season, L10 barrel%). Fit on all Sept RS Kalshi hitter rungs (true quotes);
# validated on 24 PS games (slope 0.88). Score = pts of (result - mid). Lean NO when score <= -3 pts (Oct adds the -3 pt October base).
HS=dict(mu={"sp_k":0.2244,"sp_csw":0.2689,"hot":-0.0035,"brl_l10":0.0795},sd={"sp_k":0.0497,"sp_csw":0.0208,"hot":0.0591,"brl_l10":0.0660},
        coef={"sp_k":-0.0301,"sp_csw":0.0147,"hot":0.0085,"brl_l10":0.0038})
def _loadj(path,url):
    try: return json.load(open(path))
    except Exception: return g(url)
try:
    RAWD="https://raw.githubusercontent.com/szerillo/mlb-tracker/main/data/"
    HGL=_loadj('data/hitter_gamelogs.json',RAWD+'hitter_gamelogs.json').get('hitters',{}); PGL=_loadj('data/pitcher_gamelogs.json',RAWD+'pitcher_gamelogs.json').get('pitchers',{})
except Exception: HGL={};PGL={}
HGLn={nz(v['name']):v for v in HGL.values() if v.get('name')}; PGLi={str(v.get('mlbam_id')):v for v in PGL.values()}
def _hf(h,d):
    G=[x for x in h.get('games',[]) if x['date']<d and x.get('pa')]
    if sum(x['pa'] for x in G)<150 or len(G)<10: return None
    xw=lambda L: sum(x.get('xwoba_num',0) for x in L)/max(1,sum(x['pa'] for x in L))
    bip=sum(x.get('bip',0) for x in G[-10:])
    return dict(hot=xw(G[-10:])-xw(G),brl_l10=sum(x.get('barrels',0) for x in G[-10:])/bip if bip else None)
def _sf(pid,d):
    v=PGLi.get(str(pid)); S=[x for x in (v or {}).get('starts',[]) if x['date']<d and x.get('tbf')]
    if len(S)<5: return None
    t=sum(x['tbf'] for x in S); cs=[x for x in S if x.get('csw') is not None]
    return dict(sp_bb=sum(x.get('bb',0) for x in S)/t,sp_k=sum(x['k'] for x in S)/t,sp_csw=sum(x['csw']*x['tbf'] for x in cs)/max(1,sum(x['tbf'] for x in cs)) if cs else None)
# October TB unders. 29 PS games (9/29-10/13), all Kalshi rungs, true quotes: TB 2+ NO at mid +3.4c after fee (se 1.8), TB 3+ +3.6 (se 1.3);
# hits, H+R+RBI, RBI, HR, K all ~0; Aug-Sep RS all ~0 (October regime only). Where the TB 2+ effect sits (result - mid, pre-fee): hitter xwOBA top third
# +12.6 (se 4.0), lineup slots 1-3 +11.4, HR/PA top third +10.2, BB% top third +10.3, opp SP K% top third +8.4, opp SP BB% top third +10.7 (se 2.9),
# opp SP high BB & high K +19.4 (n43), road +7.3; bottom-third xwOBA +0.4, slots 7-9 -1.6. TB 3+ is broad (+6 to +9 everywhere), best vs high-K/high-BB SP.
# 2016-25 true rates: PS TB2+ runs 7.7 pts under each hitter's own RS rate every year (TB3+ 6.0, sd 1.0); the 2026 market discounts ~5.2 / 4.5.
# Fable review 10/14 (FABLE_REPLY_october_TB_unders): keep as lean, offsets shrunk to +3 / +2.5, TB 3+ first, tags display only. One row per rung.
if any(d.month==10 for d in dates):
    _xw={}
    for v in (HGL or {}).values():
        G=[x for x in v.get('games',[]) if x.get('pa')]; pa=sum(x['pa'] for x in G)
        if pa>=150 and v.get('name'): _xw[nz(v['name'])]=sum(x.get('xwoba_num',0) for x in G)/pa
    _q=sorted(_xw.values()); _hi=_q[int(len(_q)*2/3)] if _q else 9; _lo=_q[int(len(_q)/3)] if _q else -1
    _PROB={}; _SLOT={}
    # sportsbook under prices for the same rungs (u1.5 TB = TB 2+ NO, u2.5 TB = TB 3+ NO), so the board can show the accessible version.
    # Fable 10/14: the October TB lean is a Kalshi finding and does not transfer to book TB unders without its own grade; these print as info.
    _BTB=collections.defaultdict(list)
    try:
        for d in dates:
            x=g(f"https://api.actionnetwork.com/web/v2/scoreboard/mlb/markets?bookIds={','.join(BOOKS)}&customPickTypes=core_bet_type_77_total_bases&date={d.strftime('%Y%m%d')}")
            pl_={p['id']:nz(p['full_name']) for p in x.get('players',[])}
            for bid,ev in (x.get('markets') or {}).items():
                if bid not in BOOKS: continue
                for typ,outs in ev.get('event',{}).items():
                    for o in outs:
                        if o.get('side')=='under' and o.get('odds') is not None and pl_.get(o.get('player_id')) and o.get('value') in (1.5,2.5):
                            _BTB[(pl_[o['player_id']],o['value'])].append((o['odds'],BOOKS[bid]))
    except Exception as _e: print('book TB prices skipped:',_e)
    def _btb(nm,strike,no_mid=None):
        L=_BTB.get((nz(nm),strike))
        if not L: return ''
        o,b=max(L,key=lambda t:t[0]); q=100/(o+100) if o>0 else -o/(-o+100)
        inside=no_mid is not None and q<=no_mid+0.002
        return f"; book u{strike} TB: {b} {o:+d} (implied {q:.3f}"+("; AT/INSIDE the Kalshi NO mid: the lean's fair applies at the book, log as 'OCTOBER TB UNDER (book)'" if inside else ", info: book TB unders are ungraded")+")"
    for d in dates:
        for dd in g(f"{MLB}/schedule?sportId=1&date={d}&hydrate=probablePitcher,team,lineups").get('dates',[]):
            for gm in dd['games']:
                for sd_,od in (('away','home'),('home','away')):
                    ab=gm['teams'][sd_]['team'].get('abbreviation'); pp_=gm['teams'][od].get('probablePitcher')
                    if ab and pp_: _PROB[(str(d),ab)]=pp_
                    for i,p in enumerate((gm.get('lineups') or {}).get(sd_+'Players',[])): _SLOT[nz(p['fullName'])]=i+1
    for r in R:
        if r['mid'] is None or r['ask']-r['bid']>K_('october_tb_under_spread_max',0.03) or (r['series'],r['strike']) not in (('KXMLBTB',1.5),('KXMLBTB',2.5)): continue
        code=r['event'].split('-',1)[1]; d0=codes.get(code[:7]); pl=r['ticker'].split('-')[2]
        if not d0: continue
        team=next((ab for (dd,ab) in _PROB if dd==str(d0) and pl.startswith(ab) and (code[11:].startswith(ab) or code.endswith(ab))),None)
        pp_=_PROB.get((str(d0),team)) if team else None
        sf=_sf(pp_['id'],str(d0)) if pp_ else None
        x=_xw.get(nz(pname(r))); slot=_SLOT.get(nz(pname(r)))
        # Fable review 10/14: offsets shrunk to the prior-based residual (2016-25 true drop minus the 2026 market discount):
        # TB 2+ 7.7 - 5.2 = ~2.5 -> +3; TB 3+ 6.0 - 4.5 = ~1.5, 2026 +5.4 -> +2.5. TB 3+ ranks first (survives the 9-family selection test,
        # year-to-year sd 1.0); TB 2+ second (selection p .26 alone, carried by the pooled TB result and the prior).
        # Hitter-quality / slot / SP tags are display only: the 2026 subsets conflict (xwOBA top3 +12.6 but RS-TB2+-rate top3 -0.2) and the
        # market's discount already scales with hitter quality (-2.4 / -5.3 / -8.1 by tercile vs history -5.3 / -7.7 / -9.6). They never size a row.
        eff=K_('october_tb_under_offset_tb2',0.03) if r['strike']==1.5 else K_('october_tb_under_offset_tb3',0.025)
        tags=[]; pri=2 if r['strike']==2.5 else 1
        if r['strike']==1.5:
            if x is not None and x>=_hi: tags.append('hitter xwOBA top3')
            if x is not None and x<=_lo: tags.append('hitter xwOBA bottom3')
            if slot: tags.append(f'slot {slot}')
        if sf:
            if sf['sp_k']>=0.27: tags.append(f"opp SP K% {100*sf['sp_k']:.0f} (high)")
            if sf['sp_bb']>=0.085: tags.append(f"opp SP BB% {100*sf['sp_bb']:.0f} (high)")
        no=round(1-r['mid'],3); fair=round(1-r['mid']+eff,3)
        add(3,'OCTOBER TB UNDER (lean)' if pri>=2 else 'OCTOBER TB UNDER (lean, lower priority)',r['event'],r['title'],'NO',no,fair,
            f"limit NO at the mid {no:.3f}; fair = mid + October TB residual ({100*eff:.1f} pts, shrunk 10/14), edge {100*(eff-fee(no)):+.1f} after fee; TB 3+ before TB 2+"+(" [info: "+'; '.join(tags)+"]" if tags else "")+(f"; vs {pp_['fullName']}" if pp_ else "")+_btb(pname(r),r['strike'],no)+"; one game = one small position (0.1-0.15u risk total), spread across hitters; TB 2+ at HALF weight until it clears ten OOS games (Fable 10/24); tags never size",r['ticker'])
# Postseason sub-risk hitter UNDER, v2 (Bartolo 10/10). Rebuilt on 2016-26 PS play-by-play (7,233 PS starters, pitchers excluded):
#  - old fair ran ~4 pts low for everyone (Oct contact + PA), so it is recalibrated (fit 2016-25, 2026 OOS Brier .2489 -> .2452);
#  - the profile that matters is the PLATOON START: a part-timer (RS PH-for >= 3%, 30+ starts) starting because he has the platoon edge on
#    the SP (LHB vs RHP SP / RHB vs LHP SP). LHB platoon starts: actual P(0 H) .540 vs old fair .436 (n 389); they get lifted when the LHP arrives (7th-9th);
#  - this October's own lift rate (2+ PS starts) adds +11 pts per unit (managers repeat); RS manager PH habits, elimination games and the
#    count of opposing LHP relievers add nothing once the profile is in.
# Fair P(0 H) = c + b*old + group + prior-Oct. Lean (tier 3) only for part-timer groups or 2+ October lifts, edge >= +3 pts; regulars info.
PH_MULT=[tuple(x) for x in K_('ph_mult_tiers',[(0.03,0.976),(0.10,0.930),(0.20,0.876),(1.01,0.852)])]
P0V2=K_('p0_v2',dict(c=0.069,old=0.9467,platL=0.0497,platR=0.0085,oth=-0.0253,prx=0.1138,has=-0.0214))
try:
    SUBR=json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)),'sub_risk_2026.json')))
except Exception: SUBR={}
if SUBR and any(d.month>=10 for d in dates):
    HB=collections.defaultdict(list)
    for d in dates:
        x=g(f"https://api.actionnetwork.com/web/v2/scoreboard/mlb/markets?bookIds={','.join(BOOKS)}&customPickTypes=core_bet_type_36_hits,core_bet_type_77_total_bases&date={d.strftime('%Y%m%d')}")
        pl={p['id']:nz(p['full_name']) for p in x.get('players',[])}
        for bid,ev in (x.get('markets') or {}).items():
            if bid not in BOOKS: continue
            for typ,outs in ev.get('event',{}).items():
                for o in outs:
                    if o.get('value')==0.5 and o.get('side')=='under' and o.get('odds') is not None and pl.get(o.get('player_id')):
                        HB[pl[o['player_id']]].append((o['odds'],BOOKS[bid],'H' if typ.endswith('hits') else 'TB'))
    ipr=lambda o: 100/(o+100) if o>0 else -o/(-o+100)
    # this October's lifts: starter whose lineup slot was later batted by a sub
    OCT=collections.defaultdict(lambda:[0,0])
    yr=max(dates).year
    for dd in g(f"{MLB}/schedule?sportId=1&startDate={yr}-09-25&endDate={min(dates)-dt.timedelta(days=1)}&gameType=F,D,L,W").get('dates',[]):
        for gm in dd['games']:
            if gm['status']['abstractGameState']!='Final': continue
            bx=g(f"{MLB}/game/{gm['gamePk']}/boxscore")
            for sd_ in ('away','home'):
                PP=bx.get('teams',{}).get(sd_,{}).get('players',{}); slot=collections.defaultdict(list)
                for v in PP.values():
                    if v.get('battingOrder'): slot[int(v['battingOrder'])//100].append((int(v['battingOrder']),v['person']['id'],v.get('stats',{}).get('batting',{}).get('plateAppearances',0)))
                for L in slot.values():
                    L.sort(); st=L[0]
                    if st[0]%100: continue
                    OCT[st[1]][0]+=1; OCT[st[1]][1]+=int(any(pa>0 for _,_,pa in L[1:]))
    for d in dates:
        sch=g(f"{MLB}/schedule?sportId=1&date={d}&hydrate=lineups,team,probablePitcher")
        for dd in sch.get('dates',[]):
            for gm in dd['games']:
                if gm.get('gameType')=='R' or gm.get('status',{}).get('abstractGameState')!='Preview': continue   # pregame only
                lu=gm.get('lineups') or {}
                gl=f"{gm['teams']['away']['team'].get('abbreviation','')}@{gm['teams']['home']['team'].get('abbreviation','')}"
                SPH={}
                for s_ in ('away','home'):
                    pp_=gm['teams'][s_].get('probablePitcher')
                    if not pp_: continue
                    pe=g(f"{MLB}/people/{pp_['id']}?hydrate=stats(group=[pitching],type=[season],season={yr})").get('people',[{}])[0]
                    stt=((pe.get('stats') or [{}])[0].get('splits') or [{}])[0].get('stat',{})
                    gs=stt.get('gamesStarted',0) or 0; ip=float(stt.get('inningsPitched','0') or 0)
                    opener=gs<5 or ip/max(gs,1)<4.0      # opener / bulk game: SP hand does not define the platoon start
                    SPH[s_]=(pe.get('pitchHand',{}).get('code'),opener,pp_.get('fullName'))
                for side,osd in (('awayPlayers','home'),('homePlayers','away')):
                    oh,opn,onm=SPH.get(osd,(None,True,'?'))
                    for p in lu.get(side,[]):
                        sr=SUBR.get(str(p['id']))
                        if not sr: continue
                        n=sr['starts']; rsph=sr['ph']; mult=next(m for cut,m in PH_MULT if rsph<cut)
                        hpa=(sr['h']+0.22*200)/(sr['pa']+200)*0.95; mpa=sr['pa']/n*mult; lo_=int(mpa); fr=mpa-lo_
                        p0o=(1-fr)*(1-hpa)**lo_+fr*(1-hpa)**(lo_+1)
                        bs=p.get('batSide',{}).get('code')
                        if bs is None:
                            bs=(g(f"{MLB}/people/{p['id']}").get('people',[{}])[0].get('batSide') or {}).get('code')
                        # 10/14 data fix: sub_risk_2026.json now also carries the slot-sub lift rate by opposing SP hand (a sub batted in the
                        # starter's slot, the same definition as the PS 'lifted' the v2 fit used). PH-for alone missed DH swaps (Vaughn 2.6% vs 61% vs LHP).
                        rsub=(sr.get('rep_vsL') if oh=='L' else sr.get('rep_vsR')) if oh else None
                        if rsub is None: rsub=sr.get('rep',0.0)
                        pt=(rsph>=K_('sub_risk_part_timer_ph_min',0.03) or rsub>=K_('sub_risk_part_timer_slotsub_min',0.25)) and n>=K_('sub_risk_min_starts',30)
                        platL=int(pt and not opn and bs=='L' and oh=='R'); platR=int(pt and not opn and bs=='R' and oh=='L'); oth=int(pt and not platL and not platR)
                        oc=OCT[p['id']]; has=int(oc[0]>=2); prx=(oc[1]/oc[0] if oc[0] else 0.0)*has
                        p0=P0V2['c']+P0V2['old']*p0o+P0V2['platL']*platL+P0V2['platR']*platR+P0V2['oth']*oth+P0V2['prx']*prx+P0V2['has']*has
                        q=HB.get(nz(p['fullName']),[])
                        if not q: continue
                        best=max(q,key=lambda t:t[0]); e=p0-ipr(best[0])
                        grp='platoon-start LHB' if platL else 'platoon-start RHB' if platR else 'part-timer' if oth else 'regular'
                        lean=(pt or (has and oc[1]>=2)) and e>=K_('sub_risk_lean_edge_min',0.03)
                        if not lean and e<0.02 and grp=='regular': continue
                        add(3 if lean else 4,'PS SUB-RISK HIT UNDER (lean)' if lean else 'PS SUB-RISK (info)',gl,f"{p['fullName']} under 0.5 hits",'UNDER',None,round(p0,3),
                            f"{grp} vs {onm} ({oh}{', opener: no platoon tag' if opn else ''}); RS PH-for {100*rsph:.0f}%, slot-sub vs {oh or '?'}HP {100*rsub:.0f}% ({n} starts); lifted {oc[1]} of {oc[0]} Oct starts; fair P(0 H) {p0:.3f} vs best {best[1]} {int(best[0]):+d} (u0.5 {best[2]}), edge {100*e:+.1f}. One game = one position; small size")
# 10/11: PAPER + PLAY FILTER. Walk-forward on Aug 10-Sep 28 (27k Kalshi rungs): the composite's SP-K% weight flips sign by month
# (Aug +1.3 / Sep -2.3 pts per SD) and no slice was positive in both RS months after fee. PS 9/29-10/8: flagged Hits 1+ -1.8c,
# H+R+RBI -4.4/-0.1; TB 2+/3+ +4.3/+6.7 (unflagged TB +4.9/+3.0: the October TB effect, not the score).
# So: every flag is LOGGED as paper with tags for grading; only October TB 2+/3+ rows are a play (tier 3), sized as the October TB lean.
HS_ON=True
if HS_ON and HGL and PGL:
    PROB={}; OPPT={}; HRR_LEASH_SEEN=set()
    for d in dates:
        for dd in g(f"{MLB}/schedule?sportId=1&date={d}&hydrate=probablePitcher,team").get('dates',[]):
            for gm in dd['games']:
                for sd_,od in (('away','home'),('home','away')):
                    ab=gm['teams'][sd_]['team'].get('abbreviation'); pp_=gm['teams'][od].get('probablePitcher')
                    if ab and pp_: PROB[(str(d),ab)]=pp_['id']
                    if ab: OPPT[(str(d),ab)]=gm['teams'][od]['team'].get('abbreviation')
    AB={'AZ':'ARI','WSH':'WSH','ATH':'ATH','CWS':'CWS','KC':'KC','SD':'SD','SF':'SF','TB':'TB'}
    for r in R:
        if r['series'] not in ('KXMLBHIT','KXMLBTB','KXMLBHRR') or r['mid'] is None or r['ask']-r['bid']>0.04: continue
        if (r['series'],r['strike']) not in (('KXMLBHIT',0.5),('KXMLBTB',1.5),('KXMLBTB',2.5),('KXMLBHRR',0.5),('KXMLBHRR',1.5)): continue
        code=r['event'].split('-',1)[1]; d0=codes.get(code[:7]); pl=r['ticker'].split('-')[2]
        if not d0: continue
        team=next((ab for (dd,ab) in PROB if dd==str(d0) and pl.startswith(ab) and (code[11:].startswith(ab) or code.endswith(ab))),None)
        h=HGLn.get(nz(pname(r)))
        if not team or not h: continue
        # Fable 10/25: HRR OVER vs short-leash opponent (paper, 30-row bar). 2026 PS: hitters facing a short-leash team's starter ran +6.0 (HRR 1+, 156 rungs)
        # and +6.2 (HRR 2+, 155) vs mid; vs long-leash opponents -4.3 / -5.7; difference about 11 pts, t about 1.7. Mechanism (more PAs vs the pen) should also
        # show on TB and HR and did not, so paper only, one row per hitter-game (the lower rung), no action, no second hitter row from this family.
        if PSEASON and r['series']=='KXMLBHRR' and leash(OPPT.get((str(d0),team)))=='short' and (nz(pname(r)),str(d0)) not in HRR_LEASH_SEEN:
            HRR_LEASH_SEEN.add((nz(pname(r)),str(d0))); _om=MGR.get(OPPT.get((str(d0),team))) or {}
            add(4,'HRR OVER vs short-leash opponent (paper)',r['event'],r['title'],'YES',round(r['mid'],3),round(r['mid']+K_('hrr_short_leash_offset',0.03),3),
                f"paper at the mid {r['mid']:.3f}; opponent {_om.get('manager')} PS starters avg {_om.get('mean_bf')} BF (short leash, more PAs vs the pen); log only, 30-row bar",r['ticker'])
        hf=_hf(h,str(d0)); sf=_sf(PROB[(str(d0),team)],str(d0))
        if not hf or not sf or sf['sp_csw'] is None or hf['brl_l10'] is None: continue
        x={**hf,**sf}; sc=sum(HS['coef'][f]*(x[f]-HS['mu'][f])/HS['sd'][f] for f in HS['coef'])
        octb=-0.03 if d0.month>=10 else 0.0
        e_no=-(sc+octb)-fee(1-r['mid'])
        if sc<=-0.03 and e_no>=0.02:
            # Fable review 10/14: paper only. The 'Oct TB (play)' branch is gone; the October TB under is its own rule above.
            tags=f"[rung {r['series'].replace('KXMLB','')}{int(float(r['strike'])+0.5)}+ | SPK {'hi' if sf['sp_k']>=0.245 else 'lo' if sf['sp_k']<=0.205 else 'mid'} | L10 {'cold' if hf['hot']<=-0.05 else 'hot' if hf['hot']>=0.05 else 'flat'}]"
            add(4,'HITTER UNDER vs SP (paper)',r['event'],r['title'],'NO',round(1-r['mid'],3),round(1-r['mid']-sc-octb,3),
                tags+" PAPER: log only, the hits/H+R+RBI score has no out-of-sample edge."+f" score {100*sc:+.1f} pts (opp SP K% {100*sf['sp_k']:.1f}, CSW {100*sf['sp_csw']:.1f}; hitter L10 xwOBA {hf['hot']:+.3f} vs season, L10 barrel {100*hf['brl_l10']:.1f}%)"+(" + October -3" if octb else "")+f"; NO limit at mid {1-r['mid']:.3f}, edge {100*e_no:+.1f} after fee",r['ticker'])
# HR ATTACK-ANGLE (paper, Bartolo 10/10): Kalshi HR 1+ under-prices steep-attack-angle hitters. Aug-Sep RS 9,338 rungs:
# +1.06 pts (result - mid) per SD of season attack angle after HR rate / barrel / LA / FB controls (t 2.4; Aug +1.0, Sep +1.1).
# Top quintile (Savant AA >= 13.0): +2.0 vs mid, but only +0.5 at the ask after fee; PS check (386 rungs) flat. Paper only: log, never size.
try:
    _t=urllib.request.urlopen(urllib.request.Request("https://baseballsavant.mlb.com/leaderboard/bat-tracking/swing-path-attack-angle?dateStart=2026-03-01&dateEnd="+str(max(dates))+
        "&gameType=Regular&minSwings=100&minGroupSwings=1&seasonStart=&seasonEnd=&type=batter&csv=true",headers={'User-Agent':'Mozilla/5.0'}),timeout=60).read().decode('utf-8-sig')
    AAS={}
    for row in _csv.DictReader(_io.StringIO(_t)):
        if int(float(row.get('competitive_swings') or 0))>=150:
            ln,_,fn_=row['name'].partition(', '); AAS[nz(f"{fn_} {ln}")]=float(row['attack_angle'])
except Exception: AAS={}
for r in R:
    if not AAS or r['series']!='KXMLBHR' or float(r['strike'] or 0)!=0.5 or r['mid'] is None or r['ask']-r['bid']>0.04: continue
    aa=AAS.get(nz(pname(r)))
    if aa is None or aa<13.0: continue
    fair=r['mid']+0.0106*((aa-0.5)-9.49)/3.43
    add(4,'HR ATTACK-ANGLE YES (paper)',r['event'],r['title'],'YES',r['ask'],round(fair,3),
        f"Savant attack angle {aa:.1f} deg (top quintile); model +{100*(fair-r['mid']):.1f} pts over mid; edge at ask after fee {100*(fair-r['ask']-fee(r['ask'])):+.1f}. Paper: log only (fee-free Novig at mid is the only venue where it clears)",r['ticker'])
for r in R:
    if r['series'] not in PSER or r['series']=='KXMLBHA' or r['mid'] is None or r['ask']-r['bid']>0.04: continue   # hits allowed is on the no-bet list
    p=PIN.get((nz(pname(r)),PSER[r['series']],float(r['strike'])))
    if not p: continue
    ey=p['over']-r['ask']-fee(r['ask']); en=(1-p['over'])-(1-r['bid'])-fee(1-r['bid'])
    if max(ey,en)>=0.02:
        side='YES' if ey>en else 'NO'
        add(3,'KALSHI OFF PINNACLE (ungraded)',r['event'],r['title'],side,r['ask'] if side=='YES' else 1-r['bid'],p['over'] if side=='YES' else 1-p['over'],
            f"Pinnacle o{r['strike']} {p['o']:+d} / u {p['u']:+d} (no-vig over {p['over']:.3f}) vs Kalshi {r['bid']:.2f}/{r['ask']:.2f}; edge at touch {100*max(ey,en):+.1f}; Pinnacle limit ${p['limit']}",r['ticker'])
# ---------- 5. output ----------
stamp=et_now.strftime('%Y%m%d_%H%M')
with open(os.path.join(HERE,'scan_log.jsonl'),'a') as f:
    for t in TR: f.write(json.dumps(t)+'\n')
TN={1:'TIER 1: backtested rules (bet if price holds)',2:'TIER 2: leads (half size or paper)',3:'TIER 3: weaker / already moved (watch)',4:'WATCH: information only, no backtested edge'}
L=[f"# Prop scan {et_now:%Y-%m-%d %H:%M} ET ({', '.join(str(d) for d in dates)})",'',f"{len(R)} Kalshi markets scanned; {len(P)} pitcher ladders; {sum(1 for k in SS if SS[k])} matched to season logs.",'']
for tier in (1,2,3,4):
    T=[t for t in TR if t['tier']==tier]
    if not T: continue
    L+=[f"## {TN[tier]}",'','| Rule | Game | Bet | Side | Kalshi price | Kalshi fair (mid) | Detail |','|---|---|---|---|---|---|---|']
    for t in sorted(T,key=lambda t:(t['rule'],t['event'])):
        L.append(f"| {t['rule']} | {t['event'].split('-',1)[-1]} | {t['what']} | {t['side']} | {t['price'] if t['price'] is not None else ''} | {(round(t['fair'],3) if t['fair'] is not None else '')} | {t['note']} |")
    L.append('')
L+=['## Pitcher ladders','','| Game | Pitcher | Season GS | K mkt mean | Season K/GS | Outs mkt mean | Season outs/GS | L5 outs | L5 pitches |','|---|---|---|---|---|---|---|---|---|']
for (ev,nm),D in sorted(P.items()):
    s=SS.get((ev,nm)) or {}
    f=lambda x,n=2: f"{x:.{n}f}" if isinstance(x,(int,float)) else '-'
    L.append(f"| {ev.split('-',1)[-1]} | {nm} | {s.get('gs','-')} | {f(D.get('K',{}).get('mean'))} | {f(s.get('k_gs'))} | {f(D.get('OUTS',{}).get('mean'),1)} | {f(s.get('outs_gs'),1)} | {f(s.get('l5_outs'),1)} | {f(s.get('l5_pitches'),0)} |")
open(os.path.join(HERE,f'scan_{stamp}.md'),'w').write('\n'.join(L)+'\n')
print('\n'.join(L))
print(f'[scan] skipped {SKIPPED_LIVE} triggers on games already started')
