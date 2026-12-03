#!/usr/bin/env python3
"""Sharp Props board builder + archive (brief v2, 2026-10-06 evening).

ONE place for the board logic. Runs after each prop scan and every 20 min with the order-book logger. Writes:

  data/prop_scan/board_latest.json
      What the Sharp Props tab renders: one CARD per position (pitcher x direction, early-scoring per game,
      hitter unders per game, walks, outs trades, Kalshi-vs-Pinnacle, info), plus tickets and header meta.
      The dashboard only re-prices cards with live Kalshi quotes; every rule/size/level decision is made here.
  data/prop_scan/board/YYYY-MM-DD.jsonl
      Append-only: every gradeable POSITION on the board at this run (level, rules, size, model / market fair,
      Kalshi price and cost, best book, edges, target price, status). board_grade.py grades the first appearance.
  data/prop_scan/board_close/YYYY-MM-DD.json
      Frozen once per position inside the last FREEZE_MIN minutes before first pitch: Kalshi bid/ask/mid,
      Pinnacle close (power no-vig) and the board row.

Rules follow BARTOLO_BRIEF_props_dashboard_v2_2026-10-06 and OCTOBER_RULES.md. Read-only; places nothing.
"""
import json, os, re, csv, time, datetime as dt, urllib.request, unicodedata, collections

HERE = os.path.dirname(os.path.abspath(__file__))
SCAN = os.environ.get("SCAN_DIR") or os.path.join(HERE, "..", "data", "prop_scan")
ROOT = os.path.abspath(os.path.join(SCAN, "..", ".."))
BOARD = os.path.join(SCAN, "board"); CLOSE = os.path.join(SCAN, "board_close")
API = "https://api.elections.kalshi.com/trade-api/v2"
ET = dt.timezone(dt.timedelta(hours=-4))
MON = {m: i + 1 for i, m in enumerate(['JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'])}
TEAMS = ['ARI','AZ','ATL','BAL','BOS','CHC','CWS','CHW','CIN','CLE','COL','DET','HOU','KC','LAA','LAD','MIA','MIL','MIN','NYM','NYY','ATH','OAK','PHI','PIT','SD','SF','SEA','STL','TB','TEX','TOR','WSH','WAS']
FREEZE_MIN = float(os.environ.get("FREEZE_MIN", 30))

# model fair = market fair + this many pts (brief v2 3.1). F5 / YRFI / sub-risk use the scan's own model prob.
RULE_EDGE = {'K-LENGTH UNDER': 5, 'K-SEASON-ANCHOR UNDER': 5, 'VELO-DECLINE K UNDER (paper)': 4,
             'K-LENGTH OVER': 4, 'DEEP-SPOT OVERS': 4, 'WALKS OVER (lead)': 4, 'BIG OUTS TRADE': 1.5,
             'KALSHI OFF PINNACLE (ungraded)': 0}
OCT_HIT_EDGE = 3   # October hitter unders: NO fair = Kalshi NO mid + 3 pts
RULE_TIER = {'K-LENGTH UNDER': 1, 'K-SEASON-ANCHOR UNDER': 1, 'F5 OVER': 1, 'YRFI CURVE': 1, 'YRFI CURVE (Oct-adj only)': 3,
             'RFI INFO': 4, 'K-LENGTH OVER': 2, 'DEEP-SPOT OVERS': 2, 'VELO-DECLINE K UNDER (paper)': 2, 'BIG OUTS TRADE': 2,
             'WALKS OVER (lead)': 3, 'WALKS OVER (info: low-BB% pitcher)': 4,
             'PS SUB-RISK HIT UNDER (lean)': 3, 'PS SUB-RISK (info)': 4, 'KALSHI OFF PINNACLE (ungraded)': 3,
             'HITTER UNDER vs SP (lean)': 3, 'HR ATTACK-ANGLE YES (paper)': 4,
             'HITTER UNDER vs SP (paper)': 4,
             'OCTOBER TB UNDER (lean)': 3, 'OCTOBER TB UNDER (lean, lower priority)': 3,
             'OCTOBER F5 UNDER (paper)': 4, 'OCTOBER F7 TIE NO (paper)': 4, 'F5 OVER: high F5 share (paper)': 4,
             'OCTOBER F7 TIE NO (lean, Kalshi only)': 3, 'OCTOBER EXTRAS NO (lean, Kalshi only)': 3,
             'REMATCH K UNDER (paper)': 4, 'REMATCH OUTS UNDER (paper)': 4,
             'MANAGER LEASH K UNDER (paper)': 4, 'MANAGER LEASH (no tier, info)': 4, 'HRR OVER vs short-leash opponent (paper)': 4,
             'F5 OVER (suspended for the postseason, Fable 10/24)': 4,
             'DAY-AFTER-NIGHT UNDER (paper)': 4,
             'K-LENGTH UNDER (PS paper)': 2, 'K-SEASON-ANCHOR UNDER (PS paper)': 2,
             'BIG TRADES (no backtested edge)': 4, 'PRICE MOVE': 4, 'DEPTH IMBALANCE (ungraded)': 4, 'VELO-DECLINE (price too short)': 4}
K_ORDER = ['K-LENGTH UNDER', 'K-SEASON-ANCHOR UNDER', 'VELO-DECLINE K UNDER (paper)', 'K-LENGTH OVER', 'DEEP-SPOT OVERS', 'VELO-DECLINE (price too short)']

fee = lambda p: 0.07 * p * (1 - p)
imp = lambda o: 100 / (o + 100) if o > 0 else -o / (-o + 100)
def to_am(p):
    if p is None or p <= 0.001 or p >= 0.999: return None
    return -round(100 * p / (1 - p)) if p >= .5 else round(100 * (1 - p) / p)
def max_kalshi(t):
    """highest Kalshi price (cents) whose cost incl. fee is <= t"""
    if t is None: return None
    c = None
    for x in range(1, 100):
        if x / 100 + fee(x / 100) <= t: c = x
    return c
def r3(x): return None if x is None else round(x, 4)
nz = lambda s: unicodedata.normalize('NFKD', s or '').encode('ascii', 'ignore').decode().lower().replace('.', '').replace(' jr', '').strip()

def g(u):
    for i in range(4):
        try: return json.load(urllib.request.urlopen(urllib.request.Request(u, headers={'User-Agent': 'Mozilla/5.0'}), timeout=30))
        except Exception: time.sleep(1.5 * (i + 1))
    return {}

def split_teams(t):
    for a in TEAMS:
        if t.startswith(a) and t[len(a):] in TEAMS: return a, t[len(a):]
    return None, None

def pregame(row):
    """True unless the row was logged after its game's first pitch (first pitch read from the Kalshi game code, ET).
    Rows without a Kalshi code (sportsbook-only, AWAY@HOME) are kept."""
    e = parse_event(row.get('event'))
    if not e or not e.get('start') or not row.get('ts'): return True
    try: return dt.datetime.fromisoformat(row['ts']) < dt.datetime.fromisoformat(e['start'])
    except Exception: return True

_MLB_FP = {}; _MLB_DONE = set()
def _mlb_fp(d, teams):
    """Real first pitch from MLB StatsAPI (Kalshi codes keep the listing time when a game is moved). None if not found."""
    if d not in _MLB_DONE:
        _MLB_DONE.add(d)
        try:
            for dd in g(f"https://statsapi.mlb.com/api/v1/schedule?sportId=1&date={d}&hydrate=team").get('dates', []):
                for gm in dd['games']:
                    a = norm_team(gm['teams']['away']['team'].get('abbreviation')); h = norm_team(gm['teams']['home']['team'].get('abbreviation'))
                    t = dt.datetime.fromisoformat(gm['gameDate'].replace('Z', '+00:00')); k = (d, a + h)
                    _MLB_FP[k] = min(_MLB_FP.get(k, t), t)
        except Exception: pass
    for i in range(2, len(teams) - 1):
        k = (d, norm_team(teams[:i]) + norm_team(teams[i:]))
        if k in _MLB_FP: return _MLB_FP[k]
    return None

def parse_event(ev):
    c = str(ev or '').split('-', 1)[-1]
    m = re.match(r'^(\d\d)([A-Z]{3})(\d\d)(\d\d)(\d\d)([A-Z]+?)(G\d?)?$', c)
    if not m: return None
    yy, mon, dd, hh, mi, teams = m.groups()[:6]
    away, home = split_teams(teams)
    start = dt.datetime(2000 + int(yy), MON[mon], int(dd), int(hh), int(mi), tzinfo=ET)
    mf = _mlb_fp(start.date().isoformat(), teams)
    if mf is not None: start = mf.astimezone(ET)   # MLB's scheduled first pitch wins (moved earlier or later than the Kalshi listing time)
    return {'code': c, 'away': away, 'home': home, 'label': f'{away} @ {home}' if away else teams,
            'date': start.date().isoformat(), 'start': start.isoformat()}

def norm_team(t): return {'CHW': 'CWS', 'AZ': 'ARI', 'WAS': 'WSH', 'OAK': 'ATH'}.get(t, t)

def event_of(row, kalshi_events):
    """Kalshi game code, or AWAY@HOME for sportsbook-only rows (mapped to the Kalshi code of the same game when listed)."""
    e = parse_event(row.get('event'))
    if e: return e
    m = re.match(r'^([A-Z]{2,3})@([A-Z]{2,3})$', str(row.get('event') or ''))
    d = dt.datetime.fromisoformat(row['ts']).astimezone(ET).date().isoformat()
    if m:
        a, h = norm_team(m.group(1)), norm_team(m.group(2))
        d1 = (dt.date.fromisoformat(d) + dt.timedelta(days=1)).isoformat()
        cand = [k for k in kalshi_events.values() if k['date'] in (d, d1) and norm_team(k['away'] or '') == a and norm_team(k['home'] or '') == h]
        if cand: return sorted(cand, key=lambda k: k['start'])[0]
        return {'code': f'{a}{h}-{d}', 'away': a, 'home': h, 'label': f'{a} @ {h}', 'date': d, 'start': None}
    return {'code': str(row.get('event')), 'away': None, 'home': None, 'label': str(row.get('event')), 'date': d, 'start': None}

def parse_note(n):
    n = n or ''; o = {}
    m = re.search(r'book[^:;]*:\s*([A-Za-z]+)\s*([+-]\d+)', n)
    if m: o['book'], o['book_odds'] = m.group(1), int(m.group(2))
    m = re.search(r'Pinnacle\s+([ou][\d.]+)\s*([+-]\d+)\s*\(fair\s*([\d.]+)%\)', n)
    if m: o['pin_line'], o['pin_odds'], o['pin_fair'] = m.group(1), int(m.group(2)), float(m.group(3)) / 100
    m = re.search(r'fair YRFI\s*([\d.]+)', n)
    if m: o['pin_yrfi'] = float(m.group(1))
    m = re.search(r'Kalshi total\s*([\d.]+)', n)
    if m: o['ktotal'] = float(m.group(1))
    m = re.search(r'YRFI curve\s*([\d.]+)\s*\(Oct-adj\s*([\d.]+)\)', n)
    if m: o['curve'], o['curve_oct'] = float(m.group(1)), float(m.group(2))
    m = re.search(r'taker \$\s*(\d+)% NRFI', n)
    if m: o['nrfi_pct'] = int(m.group(1))
    m = re.search(r'outs mkt\s*([\d.]+)\s*vs season\s*([\d.]+)\s*\(([+-]?[\d.]+)\)', n)
    if m: o['outs_mkt'], o['outs_season'], o['outs_gap'] = float(m.group(1)), float(m.group(2)), float(m.group(3))
    m = re.search(r'K mkt\s*([\d.]+)\s*vs season\s*([\d.]+)', n)
    if m: o['k_mkt'], o['k_season'] = float(m.group(1)), float(m.group(2))
    m = re.search(r'at\s*([\d.]+)\s*\([^)]*\);\s*now mid\s*([\d.]+)', n)
    if m: o['print_px'], o['now_mid'] = float(m.group(1)), float(m.group(2))
    m = re.search(r'(\d+)\s*starts', n)
    if m: o['starts'] = int(m.group(1))
    m = re.search(r'season BB%\s*([\d.]+)', n)
    if m: o['bb_pct'] = float(m.group(1))
    m = re.search(r'four-seam last 3\s*([\d.]+)\s*vs season\s*([\d.]+)\s*\(([+-][\d.]+)\s*mph', n)
    if m: o['velo_d3'] = float(m.group(3))
    return o

def pitcher_of(w):
    m = re.match(r'^(.*?)\s+(K|walks|outs|Outs)\b', str(w or ''))
    return m.group(1) if m else str(w or '').split(':')[0]

# Retired row names (10/14): the old aggregated October hitter row and the dead "Oct TB (play)" branch. Dropped if an old scan emits them.
RETIRED = ('OCTOBER HITTER UNDERS', 'HITTER UNDER vs SP: Oct TB (play)', 'OCTOBER YRFI YES (paper)',
           'K-LENGTH UNDER (PS paper)', 'K-SEASON-ANCHOR UNDER (PS paper)', 'OCTOBER F7 TIE NO (paper)',   # 10/24 Fable: folded / promoted
           'OCTOBER K UNDER (plain)', 'F7 TIE NO (lean)', 'EXTRAS NO (lean)')   # 10/25: plain K under superseded by MANAGER LEASH K UNDER; lean names now from the research scan
# Paper rules (log only, never a position): always the Info panel, whatever tier the scan gives them.
PAPER_INFO = ('HITTER UNDER vs SP', 'OCTOBER F5 UNDER', 'OCTOBER F7 TIE NO (paper)', 'F5 OVER: high F5 share', 'DAY-AFTER-NIGHT UNDER', 'HR ATTACK-ANGLE YES',
              'REMATCH K UNDER', 'REMATCH OUTS UNDER', 'MANAGER LEASH', 'HRR OVER vs short-leash', 'F5 OVER (suspended')
F5_SHARE_RE = re.compile(r'F5[ -]?share\s*(?:of\s+\w+\s*)?[:=]?\s*(0?\.\d+|\d{2}(?:\.\d+)?\s*%)', re.I)

def f5_share_of(note):
    m = F5_SHARE_RE.search(note or '')
    if not m: return None
    v = m.group(1).replace('%', '').strip(); v = float(v)
    return round(v / 100 if v > 1 else v, 3)

# Plain-English definition of every rule (Fable note 10/15): the first line of 'why it flagged' on the card.
RULE_WHY = {
 'K-LENGTH UNDER': 'The outs market is 2+ outs under the starter\'s season average: the market expects a short start, so the K line (which still sits near season) is too high. Fair = market + 5.',
 'K-SEASON-ANCHOR UNDER': 'The K market mean is 1+ K under the starter\'s season K per start with the outs market also short: same short-start read from the K side. Fair = market + 5.',
 'K-LENGTH UNDER (PS paper)': 'Same as K-LENGTH UNDER but logged only in October: the Aug-Sep edge did not hold out of sample in the postseason (1-3 on fills).',
 'K-SEASON-ANCHOR UNDER (PS paper)': 'Same as K-SEASON-ANCHOR UNDER, October paper.',
 'K-LENGTH OVER': 'Outs market 2+ outs over season average with the K line lagging.',
 'DEEP-SPOT OVERS': 'Outs market far above season norm (deep leash expected) and the K ladder has not moved with it.',
 'F5 OVER': 'Kalshi prices the first 5 innings at about .53 of the full-game total; the real share is .56 to .57. Fair = 0.573 x Kalshi full-game fair total, negative binomial. Backtest +39% Aug-Sep. Regular season only: suspended for the postseason (Fable 10/24).',
 'F5 OVER: high F5 share (paper)': 'Same mispricing, located: when Kalshi\'s own F5 curve is >= .545 of its full-game curve the F5 over settled +9 over the mid (both months). Paper; tag only on the live rule.',
 'YRFI CURVE': 'First-inning run probability from the empirical curve on Kalshi\'s own fair total (YRFI = 1 - 1/(1+e^-(1.92 - 0.229 T))), October lift +3.5. YES only, +2 after fee. Backtest n 65, +17%.',
 'YRFI CURVE (Oct-adj only)': 'YRFI clears the bar only with the October lift; lean.',
 'RFI INFO': 'YRFI curve vs the Kalshi ask, shown for every game; no edge at this price.',
 'WALKS OVER (lead)': 'Starter season BB% >= 8.5%: the walks market prices walks too flat across pitchers; overs on high-BB starters ran above the mid. Fair = Kalshi mid + 4.',
 'WALKS OVER (info: low-BB% pitcher)': 'Starter BB% under 8.5%: no edge (overs ran 0.8 pts below the mid). Info only.',
 'PS SUB-RISK HIT UNDER (lean)': 'Pinch-hit risk v2 (7,233 PS starters 2016-26): a part-timer starting because he has the platoon edge on the starter gets lifted late for the platoon reliever; P(0 hits) runs 6 to 10 pts above the naive fair, more if he has been lifted already this October. Lean when the best book is 3+ pts over fair.',
 'PS SUB-RISK (info)': 'Same model, below the lean bar or a regular: shown so the whole lineup\'s lift risk is visible.',
 'OCTOBER TB UNDER (lean)': 'TB 3+ NO. October true rates drop 6 pts every year 2016-25 and Kalshi discounts only ~4.5; fair = NO mid + 2.5. Limit at the mid, one position per game, TB 3+ first.',
 'OCTOBER TB UNDER (lean, lower priority)': 'TB 2+ NO. Same effect, weaker evidence (selection test p .26 alone); fair = NO mid + 3. Second to TB 3+.',
 'HITTER UNDER vs SP (paper)': 'Opposing-starter K%/CSW and hitter cold-streak score. Dead out of sample (sign flips by month); logged only.',
 'HR ATTACK-ANGLE YES (paper)': 'Hitters with Savant attack angle >= 13 deg beat the Kalshi HR 1+ mid by ~2 pts in Aug-Sep; not enough to clear the ask. Paper.',
 'DAY-AFTER-NIGHT UNDER (paper)': 'Day game (<= 2:30 local) after a night game (>= 6 PM local) the day before: listed hitters settled 3 to 4 pts under their own rate and the market does not discount; catchers 7 to 8. Paper at 150 rows; Fable\'s team-level recheck is null, prior: fades.',
 'OCTOBER F5 UNDER (paper)': 'October F5 scoring drops half a run (P(F5>=5) .43 vs .51) while the F5 market sits at regular-season level. NO on 5+/6+ when the 0.573 x total model is 3+ pts under the mid. Paper.',
 'OCTOBER F7 TIE NO (paper)': 'First-7 ties run .083 in October vs .109 RS; the market prices ~.12. Fair = NO + 3. Paper.',
 'OCTOBER F7 TIE NO (lean, Kalshi only)': 'First-7 ties run .083 in October (2016-25) vs the market\'s ~.12. Fair = NO mid + 3. Lean, 0.05u, Kalshi only, NO at the mid (Fable 10/24). One of two tails out of nine families tested: back to paper the first time it runs negative over 20 games.',
 'OCTOBER EXTRAS NO (lean, Kalshi only)': 'Extra innings run .080 in October (2016-25) vs the market\'s ~.10. Fair = NO mid + 2. Lean, 0.05u, Kalshi only, NO at the mid (Fable 10/24). Back to paper the first time it runs negative over 20 games.',
 'MANAGER LEASH K UNDER (paper)': 'The starter\'s manager has a short postseason leash (mean BF < 18.5 since 2021: Murphy, Vogt, Counsell, Cora). 2026 PS K rungs for short-leash starters settled -11.9 vs mid (20 starter-games, t -2.1); excluding Murphy -4.3 (11 games). Fair = NO mid + 4. Paper. Promotion bar: 10 short-leash starter-games from WS G3 on, rung nearest 50 at the mid, positive after fee, and the set excluding Murphy also negative vs mid.',
 'MANAGER LEASH (no tier, info)': 'Manager has fewer than 8 postseason starts since 2021: no tier, no rule fires. Info only.',
 'HRR OVER vs short-leash opponent (paper)': 'Hitters facing a short-leash team\'s starter see more of the pen: 2026 PS HRR 1+ +6.0 vs mid (156 rungs), vs long-leash -4 to -6 (t ~1.7). Should also show on TB/HR and did not, so paper; one row per hitter-game, 30-row bar.',
 'F5 OVER (suspended for the postseason, Fable 10/24)': 'Shown only to record what the regular-season F5 rule would have done. October F5 3.5 settled -10.9 vs mid (35 games) and the 2016-25 prior runs under. Not a bet.',
 'REMATCH K UNDER (paper)': 'Starter\'s second start against the same lineup in one series: 489 WS+LCS pairs 1969-2026, -0.45 K (t -3.2), mostly a shorter start. Fair = Kalshi K ladder shifted -0.4 K. Paper; one position with REMATCH OUTS if both fire.',
 'REMATCH OUTS UNDER (paper)': 'Same pairs: the second start is about one out shorter (-1.0, t -3.1) at the same run rate (earlier hook). Fair = Kalshi outs ladder shifted -1.0. Paper; most likely already priced in the October outs line.',
 'BIG OUTS TRADE': 'A $1k+ print on an outs rung; the hazard sim predicts the open-to-close move but only a limit at the open mid works.',
 'BIG TRADES (no backtested edge)': 'Large prints; informational, no edge (RFI NO flow is normal retail).',
 'PRICE MOVE': 'Mid moved 5+ pts since the last scan; informational.',
 'DEPTH IMBALANCE (ungraded)': 'Order-book depth skew; ungraded.',
 'KALSHI OFF PINNACLE (ungraded)': 'Kalshi price differs from Pinnacle no-vig; ungraded.',
 'VELO-DECLINE K UNDER (paper)': 'Four-seam velo last 3 starts under season by 1+ mph; Fable paper at 150 rows.',
 'CROSS-VENUE LAG (Fable live test)': 'Sportsbook consensus disagrees with Kalshi on a total (0.3+ runs) or ML (2+ pts); the books were right in backtest (t 3.0). Live test.',
}

TEAM_ID = {'ARI':109,'AZ':109,'ATL':144,'BAL':110,'BOS':111,'CHC':112,'CWS':145,'CHW':145,'CIN':113,'CLE':114,'COL':115,'DET':116,'HOU':117,'KC':118,'LAA':108,'LAD':119,
           'MIA':146,'MIL':158,'MIN':142,'NYM':121,'NYY':147,'ATH':133,'OAK':133,'PHI':143,'PIT':134,'SD':135,'SF':137,'SEA':136,'STL':138,'TB':139,'TEX':140,'TOR':141,'WSH':120,'WAS':120}
LOGO = lambda ab: f"https://www.mlbstatic.com/team-logos/{TEAM_ID.get(norm_team(ab), 0)}.svg"

def games_meta(cards, now):
    G = {}
    for c in cards:
        if not c.get('event') or not c.get('away'): continue
        g = G.setdefault(c['event'], {'event': c['event'], 'away': c['away'], 'home': c['home'], 'label': c['game'], 'date': c['date'],
                                      'first_pitch': c.get('first_pitch'), 'away_logo': LOGO(c['away']), 'home_logo': LOGO(c['home']),
                                      'started': bool(c.get('started')), 'n_cards': 0, 'n_positions': 0, 'levels': {}})
        g['n_cards'] += 1; g['n_positions'] += len(c.get('positions') or [])
        g['levels'][c['level']] = g['levels'].get(c['level'], 0) + 1
    out = sorted(G.values(), key=lambda g: (g['first_pitch'] or '9999', g['label']))
    for g in out:
        if g['first_pitch']:
            t = dt.datetime.fromisoformat(g['first_pitch']).astimezone(ET); g['start_et'] = t.strftime('%-I:%M %p ET'); g['start_local_day'] = t.strftime('%a %-m/%-d')
    return out


# Manager leash tiers (Fable 10/25): scripts/manager_leash.json, rebuilt after each Series game by the prop-model session; the board only reads it.
try: MGR_LEASH = json.load(open(os.path.join(HERE, 'manager_leash.json'))).get('teams', {})
except Exception: MGR_LEASH = {}
_PITCH_TEAM = {}
def mgr_of(pitcher, ev):
    """{team, manager, mean_bf, n, tier} for the starter's team, via the MLB probables for the game date."""
    if not pitcher or not ev or not MGR_LEASH: return None
    try:
        key = (ev['date'], pitcher)
        if ev['date'] not in _PITCH_TEAM:
            m = {}
            d = json.load(urllib.request.urlopen(f"https://statsapi.mlb.com/api/v1/schedule?sportId=1&date={ev['date']}&hydrate=probablePitcher,team", timeout=20))
            for dd in d.get('dates', []):
                for gm in dd['games']:
                    for sd in ('away', 'home'):
                        p_ = gm['teams'][sd].get('probablePitcher')
                        if p_: m[p_['fullName']] = gm['teams'][sd]['team'].get('abbreviation')
            _PITCH_TEAM[ev['date']] = m
        t = _PITCH_TEAM[ev['date']].get(pitcher)
        x = MGR_LEASH.get(t) if t else None
        return {'team': t, **{k: x.get(k) for k in ('manager', 'mean_bf', 'n', 'tier')}} if x else None
    except Exception: return None

def cat_of(rule):
    if rule.startswith(PAPER_INFO): return 'INFO'
    if rule.startswith(('OCTOBER F7 TIE NO (lean', 'OCTOBER EXTRAS NO (lean')): return 'GTAIL'   # game-tail leans (Fable 10/24), Kalshi only
    if rule in ('F5 OVER',) or 'RFI' in rule: return 'EARLY'
    if rule.startswith('K-') or 'DEEP-SPOT' in rule or rule.startswith('VELO-DECLINE'): return 'K'
    if rule.startswith('WALKS'): return 'WALK'
    if rule.startswith('OCTOBER TB UNDER'): return 'HSP'   # per-hitter Kalshi TB unders, one position per game (10/14 names)
    if 'HITTER UNDERS' in rule or 'SUB-RISK' in rule: return 'HIT'
    if rule == 'BIG OUTS TRADE': return 'OUTS'
    if rule.startswith('KALSHI OFF PINNACLE'): return 'KOP'
    return 'INFO'

def card_key(cat, ev, x):
    if cat == 'K': return f"{ev['code']}|K|{pitcher_of(x['what'])}|{'under' if x['side'] == 'NO' else 'over'}"
    if cat == 'EARLY': return f"{ev['code']}|EARLY"
    if cat == 'HIT': return f"{ev['code']}|HIT"
    if cat == 'HSP': return f"{ev['code']}|HSP"   # one position per game (Bartolo 10/10)
    if cat == 'WALK': return f"{ev['code']}|WALK|{pitcher_of(x['what'])}"
    return f"{ev['code']}|{x['rule']}|{x['what']}"

def load_jsonl(p):
    if not os.path.exists(p): return []
    out = []
    for l in open(p):
        try: out.append(json.loads(l))
        except Exception: pass
    return out

def power_novig(o_over, o_under):
    po, pu = imp(o_over), imp(o_under); lo, hi = 0.5, 3.0
    for _ in range(60):
        k = (lo + hi) / 2
        if po ** k + pu ** k > 1: lo = k
        else: hi = k
    return po ** k

def pricing(o, live):
    """Kalshi cost for the bet side (live if available), edges vs model and market, best venue, target prices."""
    m = live.get(o.get('ticker')) if o.get('ticker') else None
    if m and m.get('bid', 0) > 0 and 0 < m.get('ask', 0) < 1:
        o['kalshi_px'] = (1 - m['bid']) if o['side'] == 'NO' else m['ask']; o['price_src'] = 'live'
        o['kalshi_mid_side'] = (1 - (m['bid'] + m['ask']) / 2) if o['side'] == 'NO' else (m['bid'] + m['ask']) / 2
        if o.get('locked_from') and o.get('rule_edge') is not None:   # locked line: market = live Kalshi mid of the original rung
            o['market'] = o['kalshi_mid_side']; o['market_src'] = 'Kalshi mid (live)'; o['model'] = o['market'] + o['rule_edge'] / 100
    else:
        o['price_src'] = 'scan'
    px = o.get('kalshi_px'); kc = px + fee(px) if px is not None else None
    o['kalshi_cost'] = r3(kc); o['kalshi_am'] = to_am(kc)
    md, mk = o.get('model'), o.get('market')
    o['edge'] = round((md - kc) * 100, 2) if md is not None and kc is not None else None
    o['edge_mkt'] = round((mk - kc) * 100, 2) if mk is not None and kc is not None else None
    if o.get('book_odds') is not None:
        bc = imp(o['book_odds'])
        o['book_edge'] = round((md - bc) * 100, 2) if md is not None else None
        o['book_edge_mkt'] = round((mk - bc) * 100, 2) if mk is not None else None
        if kc is not None: o['best_venue'] = 'book' if bc < kc else 'kalshi'
        else: o['best_venue'] = 'book'
    if md is not None:
        o['target_am'] = to_am(md - .02)              # bet at or better than (+2 pts after fee / vig)
        o['target_kalshi_cents'] = max_kalshi(md - .02)
    return o

def build(SL, PL, live, now):
    latest = max(x['ts'] for x in SL)
    lat = dt.datetime.fromisoformat(latest).astimezone(ET)
    today = now.astimezone(ET).date()
    keep_from = (today - dt.timedelta(days=1)).isoformat()
    kev = {}
    for x in SL:
        e = parse_event(x.get('event'))
        if e: kev[e['code']] = e
    # One game = one key (Sean 10/15): Kalshi sometimes lists a game's markets under two event codes (MIL @ LAD hitter markets
    # under 26OCT152100MILLAD, everything else under 26OCT152000MILLAD). Merge codes with the same date + teams onto the
    # earliest code, so cards, tabs and the one-position-per-game rules see one game. (Doubleheaders are not split; none in October.)
    _by = collections.defaultdict(list)
    for e in kev.values(): _by[(e['date'], norm_team(e['away'] or ''), norm_team(e['home'] or ''))].append(e)
    canon = {}
    for L in _by.values():
        L.sort(key=lambda e: e['code'])          # same date + teams: the earlier listing time sorts first
        for e in L: canon[e['code']] = L[0]
    _ev = lambda x: (lambda e: canon.get(e['code'], e))(event_of(x, kev))
    hist = collections.defaultdict(lambda: collections.defaultdict(list))   # key -> ts -> rows
    meta_ev = {}
    f5_hi = {}   # game code -> F5 share from the 'F5 OVER: high F5 share' paper row on the latest scan
    for x in SL:
        if x['ts'] == latest and x['rule'].startswith('F5 OVER: high F5 share'):
            e_ = _ev(x); f5_hi[e_['code']] = f5_share_of(x.get('note')) or True
    for x in SL:
        if x['rule'].startswith(RETIRED): continue
        if 'hits allowed' in (x.get('what') or '').lower() or str(x.get('ticker') or '').startswith('KXMLBHA'): continue   # no-bet market
        ev = _ev(x)
        if (ev['date'] or '') < keep_from: continue
        cat = cat_of(x['rule'])
        if cat == 'INFO' and x['ts'] != latest: continue
        k = card_key(cat, ev, x)
        hist[k][x['ts']].append(x); meta_ev[k] = (ev, cat)
    cards = []
    for k, by_ts in hist.items():
        ev, cat = meta_ev[k]
        tss = sorted(by_ts); last_ts = tss[-1]; rows = by_ts[last_ts]; live_now = last_ts == latest
        first_ts = tss[0]; first_rows = by_ts[first_ts]
        started = ev['start'] and dt.datetime.fromisoformat(ev['start']) <= now
        tier = min(r['tier'] for r in rows); rules = sorted({r['rule'] for r in rows}, key=lambda r: (RULE_TIER.get(r, 9), r))
        if not live_now and (started or tier > 2 or cat not in ('K', 'EARLY')): continue
        c = {'key': k, 'cat': cat, 'game': ev['label'], 'event': ev['code'], 'date': ev['date'], 'first_pitch': ev['start'],
             'away': ev['away'], 'home': ev['home'], 'tier': tier, 'rules': rules, 'live': live_now,
             'first_seen': first_ts, 'last_seen': last_ts, 'n_scans': len(tss), 'notes': [{'rule': r['rule'], 'note': r['note']} for r in rows], 'badges': []}
        c['started'] = bool(started)
        def _why(r):
            w = RULE_WHY.get(r)
            m = re.match(r'Same as ([A-Z0-9 :()\-]+?)(?: but|,|\.)', w or '')
            base = RULE_WHY.get(m.group(1).strip()) if m else None
            return f"{w} Base rule: {base}" if base else w
        c['why'] = [{'rule': r, 'why': _why(r)} for r in rules if RULE_WHY.get(r)]
        if started: live_g = {}   # in-game quotes are not pregame prices
        else: live_g = live
        N = parse_note('; '.join(r.get('note') or '' for r in rows))
        if cat == 'K':
            main = sorted(rows, key=lambda r: (r['tier'], K_ORDER.index(r['rule']) if r['rule'] in K_ORDER else 9))[0]
            first = sorted(first_rows, key=lambda r: r['tier'])[0]
            c.update(label=main['what'], side=main['side'], ticker=main.get('ticker'), pitcher=pitcher_of(main['what']),
                     direction='under' if main['side'] == 'NO' else 'over', kalshi_px=main.get('price'), first_px=first.get('price'))
            if first['what'] != main['what']:   # line lock: keep the first trigger's line, show the move
                c.update(locked_from=first['what'], label=first['what'], ticker=first.get('ticker'), now_label=main['what'],
                         now_ticker=main.get('ticker'), now_price=main.get('price'), kalshi_px=None)
            stake_rules = [r for r in rules if RULE_TIER.get(r, 9) <= 2]
            re_ = max([RULE_EDGE.get(r, 0) for r in stake_rules] + [0])
            pin = N.get('pin_fair') if 'locked_from' not in c else None
            mid = main.get('fair') if 'locked_from' not in c else None
            c['market'] = pin if pin is not None else mid; c['market_src'] = 'Pinnacle no-vig' if pin is not None else 'Kalshi mid'
            c['model'] = c['market'] + re_ / 100 if c['market'] is not None and stake_rules else None
            c['model_src'] = f"market + {re_:g}"; c['rule_edge'] = re_
            if 'locked_from' not in c and N.get('book_odds') is not None: c['book'], c['book_odds'] = N['book'], N['book_odds']
            c['inputs'] = {k2: N[k2] for k2 in ('outs_mkt', 'outs_season', 'outs_gap', 'k_mkt', 'k_season', 'starts', 'velo_d3') if k2 in N}
            if 'K-LENGTH UNDER' in rules: size = '½ unit'
            elif 'K-SEASON-ANCHOR UNDER' in rules:
                small = (N.get('starts') is not None and N['starts'] < 10) or (N.get('outs_gap') is not None and N['outs_gap'] > -2)
                size = '¼ unit' if small else '½ unit'
                if small: c['badges'].append('small sample / outs gap under 2: ¼')
            elif 'VELO-DECLINE K UNDER (paper)' in rules: size = 'paper / ¼'
            elif any(r in rules for r in ('K-LENGTH OVER', 'DEEP-SPOT OVERS')): size = '¼ unit'
            else: size = 'none'
            if 'VELO-DECLINE K UNDER (paper)' in rules: c['badges'].append('paper (Fable)')
            if tier == 1:
                conf = lat.date().isoformat() == ev['date'] and lat.hour >= 10
                c['level'] = 'bet' if conf else 'pending'
                c['status'] = f"Confirmed on the {lat.strftime('%-I:%M %p')} ET scan" if conf else 'Seen only on early scan(s): confirm on the 10 AM run'
            else: c['level'] = {2: 'lead'}.get(tier, 'info')
            c['size'] = size; c['panel'] = 'A' if tier == 1 else ('B' if tier == 2 else 'E')
            c['positions'] = [pos_from(c)]
        elif cat == 'EARLY':
            y = next((r for r in rows if 'RFI' in r['rule']), None); f5 = [r for r in rows if r['rule'] == 'F5 OVER']
            c['label'] = 'Early scoring (YRFI / F5 overs)'; c['side'] = 'YES'
            yr = None
            if y:
                Ny = parse_note(y['note'])
                model = Ny.get('curve_oct') if y['rule'] == 'YRFI CURVE (Oct-adj only)' else Ny.get('curve')
                yr = {'rule': y['rule'], 'ticker': y.get('ticker'), 'kalshi_px': y.get('price'), 'model': model,
                      'model_src': 'curve, Oct-adj (pending Fable)' if y['rule'] == 'YRFI CURVE (Oct-adj only)' else 'curve on Kalshi total',
                      'curve': Ny.get('curve'), 'curve_oct': Ny.get('curve_oct'), 'ktotal': Ny.get('ktotal'),
                      'market': Ny.get('pin_yrfi'), 'market_src': 'Pinnacle no-vig' if Ny.get('pin_yrfi') is not None else None,
                      'nrfi_pct': Ny.get('nrfi_pct'), 'side': 'YES', 'label': 'YRFI', 'cat': 'RFI',
                      'level': {'YRFI CURVE': 'bet', 'YRFI CURVE (Oct-adj only)': 'lean'}.get(y['rule'], 'info')}
                pricing(yr, live_g)
            rungs = []
            for r in f5:
                m = re.search(r'F5 o([\d.]+)', r['what'])
                rr = {'rule': 'F5 OVER', 'ticker': r.get('ticker'), 'kalshi_px': r.get('price'), 'model': r.get('fair'), 'model_src': 'F5 NB on Kalshi total',
                      'market': None, 'side': 'YES', 'label': f"F5 o{m.group(1) if m else '?'}", 'strike': float(m.group(1)) if m else None, 'cat': 'F5', 'level': 'bet'}
                sh = f5_share_of(r.get('note')); hi = f5_hi.get(ev['code'])
                if sh is None and isinstance(hi, float): sh = hi
                if sh is not None: rr['f5_share'] = sh
                if hi or (sh is not None and sh >= 0.545): rr['f5_share_high'] = True   # top quartile (>= .545): tag only, never changes size or edge
                pricing(rr, live_g); rungs.append(rr)
            rungs.sort(key=lambda r: -(r['edge'] if r.get('edge') is not None else -99))
            c['yrfi'] = yr; c['f5'] = rungs
            if f5_hi.get(ev['code']): c['badges'].append('high F5 share' + (f" {f5_hi[ev['code']]:.3f}" if isinstance(f5_hi[ev['code']], float) else ''))
            has1 = bool(rungs) or (yr and yr['rule'] == 'YRFI CURVE')
            c['level'] = 'bet' if has1 else ('lean' if yr and yr['rule'] == 'YRFI CURVE (Oct-adj only)' else 'info')
            c['size'] = 'small, one position' if has1 else ('small, late only' if c['level'] == 'lean' else 'none')
            c['panel'] = 'A' if has1 else 'C'
            c['positions'] = [pos_from({**c, **yr, 'rules': [yr['rule']], 'key': f"{ev['code']}|RFI", 'level': yr['level'], 'size': c['size'] if yr['level'] != 'info' else 'none'})] if yr else []
            if rungs: c['positions'].append(pos_from({**c, **rungs[0], 'rules': ['F5 OVER'], 'key': f"{ev['code']}|F5", 'size': c['size']}))
        elif cat == 'WALK':
            x = rows[0]
            c.update(label=x['what'], side='YES', ticker=x.get('ticker'), pitcher=pitcher_of(x['what']), kalshi_px=x.get('price'), first_px=first_rows[0].get('price'))
            c['market'] = N.get('pin_fair') if N.get('pin_fair') is not None else x.get('fair'); c['market_src'] = 'Pinnacle no-vig' if N.get('pin_fair') is not None else 'Kalshi mid'
            lead = x['rule'] == 'WALKS OVER (lead)'
            c['model'] = (x['fair'] + .04) if (lead and x.get('fair') is not None) else None; c['model_src'] = 'Kalshi mid + 4'
            if N.get('book_odds') is not None: c['book'], c['book_odds'] = N['book'], N['book_odds']
            c['inputs'] = {'bb_pct': N.get('bb_pct')}
            c['level'] = 'lean' if lead else 'info'; c['size'] = '¼ unit' if lead else 'none'; c['panel'] = 'D' if lead else 'E'
            c['positions'] = [pos_from(c)]
        elif cat == 'HIT':
            c['label'] = 'Hitter unders'; c['side'] = 'NO'
            octr = next((r for r in rows if r['rule'].startswith('OCTOBER')), None); rungs = []
            if octr:
                top = (octr['note'] or '').split('top:', 1)[-1]
                for part in top.split(';'):
                    m = re.match(r'\s*(.*?)\s+mid\s+([\d.]+)\s*$', part)
                    if not m: continue
                    mid_yes = float(m.group(2)); no_mid = 1 - mid_yes; fair = no_mid + OCT_HIT_EDGE / 100
                    rungs.append({'market': m.group(1), 'yes_mid': mid_yes, 'no_limit': round(no_mid, 3), 'no_fair': round(fair, 3),
                                  'edge_at_limit': round((fair - no_mid - fee(no_mid)) * 100, 2), 'buy_no_cents': max_kalshi(fair - .02)})
                c['oct_count'] = re.match(r'(\d+)', octr['what']).group(1) if re.match(r'(\d+)', octr['what']) else None
            subs = []
            for r in rows:
                if 'SUB-RISK' not in r['rule']: continue
                n = r['note'] or ''; s = {'rule': r['rule'], 'label': r['what'], 'model': r.get('fair'), 'lean': r['tier'] == 3}
                m = re.search(r'best\s+(\S+)\s+([+-]\d+)\s*\(u0\.5\s*(\w+)\)', n)
                if m: s['book'], s['book_odds'], s['book_mkt'] = m.group(1), int(m.group(2)), m.group(3)
                for fld, pat in (('ph_pct', r'(?:pinch-hit-for|PH-for)\s*(\d+)%'), ('le2_pct', r'<=2 PA\s*(\d+)%'), ('starts', r'\((\d+) starts\)')):
                    m = re.search(pat, n)
                    if m: s[fld] = int(m.group(1))
                m = re.search(r'opp SP (.*?) ([\d.]+) outs/start', n)   # v1 notes
                if m: s['opp_sp'], s['opp_outs'] = m.group(1), float(m.group(2)); s['short_leash'] = s['opp_outs'] < 15
                m = re.match(r'\s*(platoon-start LHB|platoon-start RHB|part-timer|regular) vs (.*?) \((\w*)(, opener)?', n)   # v2 notes (10/10)
                if m: s['profile'], s['opp_sp'], s['opp_hand'], s['opener'] = m.group(1), m.group(2), m.group(3), bool(m.group(4))
                m = re.search(r'lifted (\d+) of (\d+) Oct starts', n)
                if m: s['oct_lifted'], s['oct_starts'] = int(m.group(1)), int(m.group(2))
                m = re.search(r'slot-sub vs (\wHP) (\d+)%', n)
                if m: s['slot_sub_hand'], s['slot_sub_pct'] = m.group(1), int(m.group(2))
                m = re.search(r'\bslot (\d)\b', n)
                if m: s['slot'] = int(m.group(1))
                m = re.search(r'\bbats ([LRS])\b', n)
                if m: s['bats'] = m.group(1)
                m = re.search(r'Kalshi hits 1\+ NO mid ([\d.]+)', n)
                if m: s['kalshi_no_mid'] = float(m.group(1))
                s['note'] = n
                if s.get('book_odds') is not None and s.get('model') is not None:
                    s['edge'] = round((s['model'] - imp(s['book_odds'])) * 100, 2); s['target_am'] = to_am(s['model'] - .02)
                subs.append(s)
            subs.sort(key=lambda s: (not s['lean'], -(s.get('edge') or -99)))
            c['oct_rungs'] = rungs[:8]; c['subs'] = subs
            lean = any(r['tier'] == 3 for r in rows)
            c['level'] = 'lean' if lean else 'info'; c['size'] = 'small, spread (cap the game)' if lean else 'none'; c['panel'] = 'D' if lean else 'E'
            c['positions'] = [pos_from({**c, 'key': f"{k}|{s['label']}", 'label': s['label'], 'side': 'UNDER', 'model': s.get('model'),
                                        'book': s.get('book'), 'book_odds': s.get('book_odds'), 'level': 'lean' if s['lean'] else 'info', 'ticker': None})
                              for s in subs[:1] if s['lean']]   # sub-risk v2 (10/10): one game = one position, the best-edge lean
            if subs and subs[0]['lean']: subs[0]['position'] = True
        elif cat == 'HSP':
            # October TB unders (Fable 10/14): OCTOBER TB UNDER (lean) = TB 3+, (lean, lower priority) = TB 2+. Every firing rung is shown;
            # one position per game, TB 3+ first. HITTER UNDER vs SP is paper and goes to Info.
            def _e(r): return (r['fair'] - r['price'] - fee(r['price'])) if r.get('fair') is not None and r.get('price') is not None else -9
            best = {}
            for r in rows:   # one row per rung; a playable (tier-3) row beats a paper row on the same rung
                cur = best.get(r['what'])
                if cur is None or (r['tier'], -_e(r)) < (cur['tier'], -_e(cur)): best[r['what']] = r
            rs = sorted(best.values(), key=lambda r: (r['tier'] > 3, 'lower priority' in r['rule'], -_e(r)))
            x = rs[0]; playable = x['tier'] <= 3
            c.update(label=x['what'], side='NO', ticker=x.get('ticker'), kalshi_px=x.get('price'), rule=x['rule'],
                     market=x.get('price'), market_src='Kalshi NO mid', model=x.get('fair'),
                     model_src='PS TB effect (mid + 2.5 TB 3+ / + 3 TB 2+)')
            def _tags(n):
                m = re.search(r'\[info: (.*?)\]', n or ''); return m.group(1) if m else None
            def _book(n):
                m = re.search(r'book u[\d.]+ TB: (\S+) ([+-]\d+)', n or ''); return (m.group(1), int(m.group(2))) if m else (None, None)
            c['hsp_rungs'] = [{'label': r['what'], 'rule': r['rule'], 'ticker': r.get('ticker'), 'no_limit': r.get('price'), 'no_fair': r.get('fair'),
                               'edge_at_limit': round(_e(r) * 100, 2), 'note': r.get('note'), 'tags': _tags(r.get('note')),
                               'book': _book(r.get('note'))[0], 'book_odds': _book(r.get('note'))[1],
                               'book_inside_mid': bool(re.search(r'AT/INSIDE the Kalshi NO mid', r.get('note') or ''))} for r in rs[:60]]
            c['level'] = 'lean' if playable else 'info'
            c['size'] = '0.1-0.15u total per game (half if a game/team-total under on this game), NO limit at the mid, TB 3+ first' if playable else 'none'
            c['panel'] = 'D' if playable else 'E'
            c['positions'] = [pos_from(c)] if playable else []
        else:   # OUTS, KOP, INFO
            x = rows[0]
            c.update(label=x['what'], side=x['side'], ticker=x.get('ticker'), kalshi_px=x.get('price'), first_px=first_rows[0].get('price'))
            if cat == 'OUTS':
                c['market'] = x.get('fair'); c['market_src'] = 'Kalshi mid'; c['model'] = (x['fair'] + RULE_EDGE['BIG OUTS TRADE'] / 100) if x.get('fair') is not None else None
                c['model_src'] = 'market + 1.5'
                mv = abs(N['print_px'] - N['now_mid']) * 100 if N.get('print_px') is not None and N.get('now_mid') is not None else None
                if x['tier'] == 3 or (mv is not None and mv > 2):
                    c['level'] = 'missed'; c['size'] = 'none'; c['status'] = f"Price moved {mv:.0f}¢ from the print" if mv is not None else 'Price already moved'
                else: c['level'] = 'lead'; c['size'] = '¼ unit'
                c['panel'] = 'B'
            elif cat == 'GTAIL':   # F7 TIE NO / EXTRAS NO leans (Fable 10/24): 0.05u, Kalshi only, NO at the mid
                c['market'] = x.get('price'); c['market_src'] = 'Kalshi mid'; c['model'] = x.get('fair'); c['model_src'] = 'October prior (2016-25)'
                c['level'] = 'lean'; c['size'] = '0.05u, Kalshi only, NO at the mid'; c['panel'] = 'D'
                c['badges'].append('back to paper if negative over 20 games')
            elif cat == 'KOP':
                c['market'] = x.get('fair'); c['market_src'] = 'Pinnacle no-vig'; c['model'] = x.get('fair'); c['model_src'] = 'Pinnacle no-vig'
                c['level'] = 'watch'; c['size'] = 'paper'; c['badges'].append('ungraded'); c['panel'] = 'B'
            else:
                c['level'] = 'info'; c['size'] = 'none'; c['panel'] = 'E'
                paper = 'paper' in x['rule'] or x['rule'].startswith(PAPER_INFO)
                c['badges'].append('paper: log only' if paper else 'no backtested edge')
                if x['rule'].startswith('F5 OVER: high F5 share'):
                    sh = f5_share_of(x.get('note'))
                    if sh is not None: c['inputs'] = {'f5_share': sh}
            c['positions'] = [pos_from(c)] if cat != 'INFO' else []
        if not live_now:
            c['level'] = 'gone'; c['panel'] = 'E'; c['status'] = f"No longer firing (last seen {dt.datetime.fromisoformat(last_ts).astimezone(ET).strftime('%-I:%M %p')} ET)"
            c['positions'] = []
        if cat in ('K', 'OUTS', 'WALK') or any(r.startswith(('MANAGER LEASH', 'REMATCH')) for r in rules):   # manager / leash on every pitcher card
            ml = mgr_of(c.get('pitcher') or pitcher_of(c.get('label')), ev)
            if ml: c['manager_leash'] = ml
        if cat not in ('EARLY', 'HIT'): pricing(c, live_g)
        for p in c.get('positions', []): pricing(p, live_g)
        cards.append(c)
    return latest, cards

def pos_from(c):
    """A gradeable position (what board_grade.py reads)."""
    keys = ('key', 'cat', 'rule_edge', 'game', 'event', 'first_pitch', 'rules', 'rule', 'label', 'side', 'ticker', 'level', 'size', 'model', 'model_src',
            'market', 'market_src', 'book', 'book_odds', 'kalshi_px', 'first_seen', 'locked_from', 'now_label', 'status', 'f5_share')
    p = {k: c.get(k) for k in keys if c.get(k) is not None}
    if 'rule' in p and 'rules' not in p: p['rules'] = [p['rule']]
    return p

# ---------- Kalshi cross-venue lag (Fable live test), moved here from the retired Sharp Sides tab ----------
def lag_cards(now, live):
    """Read the lag-rule cards sides_board.py wrote (data/game_lines/board_latest.json) and show them in Leads.
    Graded by sides_grade.py (game_lines archive), so no positions here (no double counting)."""
    p = os.path.join(ROOT, 'data', 'game_lines', 'board_latest.json')
    try: B = json.load(open(p))
    except Exception: return []
    built = dt.datetime.fromisoformat(B['meta']['built'])
    if (now - built).total_seconds() > 45 * 60: return []   # stale: the 20-minute job has not run
    out, seen = [], set()
    for c in B.get('cards', []):
        if not str(c.get('mkt', '')).startswith('lag') or c.get('started'): continue
        k = f"{c['date']}|{c['game']}|LAG|{c['label']}"
        if k in seen: continue
        seen.add(k)
        d = {'key': k, 'cat': 'LAG', 'game': c['game'], 'event': c.get('kalshi_event') or c['game'], 'date': c['date'], 'first_pitch': c['first_pitch'],
             'away': c.get('away'), 'home': c.get('home'), 'tier': 2, 'rules': ['CROSS-VENUE LAG (Fable live test)'], 'live': True,
             'first_seen': B['meta']['built'], 'last_seen': B['meta']['built'], 'n_scans': 1, 'started': False,
             'notes': [{'rule': 'CROSS-VENUE LAG (Fable live test)', 'note': '; '.join(c.get('chips') or [])}],
             'badges': ['Fable live test'], 'label': c['label'], 'side': c.get('kalshi_side') or 'YES', 'ticker': c.get('ticker'),
             'kalshi_px': c.get('kalshi_px'), 'model': c.get('model'), 'model_src': c.get('market_fair_src'),
             'market': c.get('market_fair'), 'market_src': c.get('market_fair_src'), 'level': 'lead', 'size': 'small (live test)',
             'panel': 'B', 'positions': []}
        pricing(d, live)
        out.append(d)
    return out

# ---------- tickets ----------
def read_tickets():
    out = []
    for p in (os.path.join(ROOT, 'data', 'fills.csv'), os.path.join(SCAN, 'tickets.csv'), os.path.join(SCAN, 'october_ticket_log.csv'), os.path.join(ROOT, 'october_ticket_log.csv'), os.path.join(ROOT, 'data', 'october_ticket_log.csv')):
        if not os.path.exists(p): continue
        for r in csv.DictReader(open(p)):
            if not (r.get('date') or '').strip(): continue
            if 'notes' in r and 'example row' in (r.get('notes') or ''): continue
            if (r.get('result') or '').upper() == 'VOID': continue
            if 'fill_ts' in r:   # data/fills.csv (fill_log.py)
                bet = ' '.join(x for x in (r.get('player') if r.get('player') not in (None, '', '-') else None, r.get('market'), r.get('side'), r.get('line')) if x)
            else: bet = r.get('bet') or ' '.join(x for x in (r.get('market'), r.get('selection'), r.get('line')) if x)
            price = r.get('price') or r.get('price_paid') or r.get('book_price')
            out.append({'date': r['date'].strip(), 'game': (r.get('game') or '').strip(), 'bet': bet.strip(), 'book': (r.get('book') or '').strip(),
                        'price': (price or '').strip(), 'size': (r.get('size') or r.get('stake') or '').strip(), 'src': os.path.basename(p)})
    return out

def ticket_teams(t):
    m = re.search(r'([A-Z]{2,3})\s*@\s*([A-Z]{2,3})', t.get('game') or '')
    return (norm_team(m.group(1)), norm_team(m.group(2))) if m else (None, None)

def overlaps(tickets, cards):
    """Flag tickets that share a view with a live card: same pitcher (outs vs K), same early-scoring game, opposite sides."""
    for t in tickets:
        a, h = ticket_teams(t); t['flags'] = []; txt = (t['bet'] or '').lower()
        for c in cards:
            if c['level'] in ('info', 'gone') or c.get('date') != t['date']: continue
            if not (a and {norm_team(c.get('away') or ''), norm_team(c.get('home') or '')} == {a, h}): continue
            if c['cat'] in ('K', 'WALK') and c.get('pitcher'):
                last = c['pitcher'].split()[-1].lower()
                if last in txt:
                    under = c.get('direction') == 'under' or c.get('side') == 'NO'
                    t_over = bool(re.search(r'\bover\b|\bo\d|\byes\b', txt)); t_under = bool(re.search(r'\bunder\b|\bu\d|\bno\b', txt))
                    clash = (under and t_over and 'out' in txt) or (not under and t_under and 'out' in txt)
                    t['flags'].append({'card': c['key'], 'text': f"{c['label']}: same pitcher, one view of his outing" + (" (CONFLICT: opposite direction)" if clash else '')})
            if c['cat'] == 'EARLY' and re.search(r'yrfi|nrfi|1st|first|f5', txt):
                clash = 'nrfi' in txt
                t['flags'].append({'card': c['key'], 'text': "Early-scoring card in this game: one position" + (" (CONFLICT: NRFI vs YRFI card)" if clash else '')})
    return tickets

def main():
    SL = load_jsonl(os.path.join(SCAN, 'scan_log.jsonl')); PL = load_jsonl(os.path.join(SCAN, 'pinnacle_log.jsonl'))
    SL = [x for x in SL if pregame(x)]   # old scan rows logged after first pitch carry live-game prices: never use them
    if not SL: print('[board] no scan_log yet'); return
    now = dt.datetime.now(dt.timezone.utc); now_s = now.isoformat()
    latest = max(x['ts'] for x in SL)
    tickers = sorted({x['ticker'] for x in SL if x.get('ticker') and x['ts'] >= (now - dt.timedelta(days=2)).isoformat()})
    live = {}
    for i in range(0, len(tickers), 100):
        d = g(f"{API}/markets?limit=1000&tickers={','.join(tickers[i:i + 100])}")
        for m in d.get('markets', []):
            live[m['ticker']] = {'bid': float(m.get('yes_bid_dollars') or 0), 'ask': float(m.get('yes_ask_dollars') or 0), 'status': m.get('status')}
    latest, cards = build(SL, PL, live, now)
    cards += lag_cards(now, live)
    tickets = overlaps(read_tickets(), cards)
    velo_logged = len({(x['event'], pitcher_of(x['what'])) for x in SL if x['rule'] == 'VELO-DECLINE K UNDER (paper)'})
    pin_n = sum(1 for x in PL if x.get('ts') == latest)
    meta = {'built': now_s, 'latest_scan': latest, 'pinnacle_rows_latest': pin_n, 'velo_logged': velo_logged,
            'fable_review': {'VELO-DECLINE K UNDER (paper)': 150, 'HR anchor (paper, not in scan)': 200},
            'rule_tier': RULE_TIER}
    json.dump({'meta': meta, 'games': games_meta(cards, now), 'cards': cards, 'tickets': tickets}, open(os.path.join(SCAN, 'board_latest.json'), 'w'), indent=0, default=str)
    # archive positions (live, game not started)
    os.makedirs(BOARD, exist_ok=True); os.makedirs(CLOSE, exist_ok=True)
    by_date = collections.defaultdict(list)
    for c in cards:
        if not c['live']: continue
        if c.get('first_pitch') and dt.datetime.fromisoformat(c['first_pitch']) <= now: continue
        for p in c.get('positions', []): by_date[(c.get('first_pitch') or c.get('date') or now_s)[:10]].append(p)
    n = 0
    for d, rows in by_date.items():
        with open(os.path.join(BOARD, f'{d}.jsonl'), 'a') as f:
            for o in rows: f.write(json.dumps({'ts': now_s, 'scan_ts': latest, **o}, default=str) + '\n'); n += 1
    frozen = 0
    for d, rows in by_date.items():
        p = os.path.join(CLOSE, f'{d}.json'); cur = json.load(open(p)) if os.path.exists(p) else {}; changed = False
        for o in rows:
            fp = dt.datetime.fromisoformat(o['first_pitch']) if o.get('first_pitch') else None
            if not fp or o['key'] in cur: continue
            mins = (fp - now).total_seconds() / 60
            if not (0 <= mins <= FREEZE_MIN): continue
            m = live.get(o.get('ticker')) or {}
            mid = (m['bid'] + m['ask']) / 2 if m.get('bid') and m.get('ask') else None
            cur[o['key']] = {'frozen_at': now_s, 'mins_to_first_pitch': round(mins, 1),
                             'kalshi_close': {'bid': m.get('bid'), 'ask': m.get('ask'), 'mid_yes': mid,
                                              'mid_side': (1 - mid if o.get('side') == 'NO' else mid) if mid is not None else None},
                             'pinnacle_close': pinnacle_close(PL, o), 'board': o}
            changed = True; frozen += 1
        if changed: json.dump(cur, open(p, 'w'), indent=1, default=str)
    print(f'[board] {len(cards)} cards, {n} positions archived; {frozen} closes frozen; {len(tickets)} tickets; latest scan {latest}')

def pinnacle_close(PL, o):
    """Last Pinnacle quote before first pitch for the position's player/stat/line, as a no-vig prob for the bet side."""
    if not o.get('first_pitch'): return None
    fp = dt.datetime.fromisoformat(o['first_pitch'])
    if o.get('cat') == 'RFI':
        cand = [r for r in PL if r.get('stat') == 'RFI' and r.get('start') and abs((dt.datetime.fromisoformat(r['start'].replace('Z', '+00:00')) - fp).total_seconds()) < 3 * 3600]
        side_over = True
    else:
        m = re.match(r'^(.*?)\s+(K|walks)\s+([ou])([\d.]+)', o.get('label') or '')
        if not m: return None
        name, stat, ou, line = nz(m.group(1)), {'K': 'K', 'walks': 'BB'}[m.group(2)], m.group(3), float(m.group(4))
        cand = [r for r in PL if r.get('name') == name and r.get('stat') == stat and float(r.get('line') or -1) == line]
        side_over = ou == 'o'
    cand = [r for r in cand if dt.datetime.fromisoformat(r['ts']).astimezone(ET) <= fp and r.get('over') and r.get('under')]
    if not cand: return None
    r = max(cand, key=lambda r: r['ts'])
    p_over = power_novig(r['over'], r['under'])
    return {'ts': r['ts'], 'over': r['over'], 'under': r['under'], 'p_side': round(p_over if side_over else 1 - p_over, 4), 'limit': r.get('limit')}

if __name__ == '__main__':
    main()
