/* BARTOLO skin (Dec 9): kit masthead (Pancho kept as the logo), Day by default, a saved Night choice kept, ?tab= deep links,
   and a team strip from data/team_futures.json.
   Dec 16: the 2026 season is over, so the file's composite wins/losses ARE the 2026 final records (rounded, 30/30 match
   MLB standings). The strip now says "2026 final" and shows W-L only; the old Mkt/Diff rows compared a finished season to
   a frozen in-season line and were dropped. Any other season hides the strip until the 2027 run wires its own label. */
(function () {
  if (!window.PK) return;
  // Day is the default. A reader who saved Night (mlb_theme=dark via the old toggle) keeps Night.
  let saved = null; try { saved = localStorage.getItem('mlb_theme'); } catch (e) {}
  const setNight = n => { document.body.classList.toggle('light-theme', !n); document.body.classList.toggle('pk-night', n); };
  setNight(saved === 'dark');
  const hdr = document.querySelector('body>header');
  const pancho = document.querySelector('body>header .brand-logo');
  const logo = pancho ? pancho.outerHTML.replace('width="84" height="84"', 'width="52" height="52"') : '';
  PK.mount(hdr, PK.mast({
    word: 'B.A.R.T.O.L.O.', href: './', tagline: 'MLB slate · lineups · bullpens · futures',
    icon: logo, util: [['Scoreboard', '?tab=scoreboard'], ['Lineups', '?tab=lineups'], ['Bullpen', '?tab=bullpen'], ['Futures', '?tab=futures']],
  }), 'before');
  // the reader's Day/Night switch moves into the masthead utility bar; the page's own handler saves the choice
  const tb = document.getElementById('theme-toggle'), ud = document.querySelector('.pk-util .pk-wrap');
  if (tb) { if (ud) ud.appendChild(tb); tb.addEventListener('click', () => setTimeout(() => document.body.classList.toggle('pk-night', !document.body.classList.contains('light-theme')), 0)); }
  // deep link: ?tab=bullpen opens that tab (the old site had no URL per tab)
  const want = new URLSearchParams(location.search).get('tab');
  if (want) window.addEventListener('load', () => { const b = document.querySelector(`.tabs .tab[data-tab="${CSS.escape(want)}"]`); if (b) b.click(); });
  // keep the active tab visible in the one-row tab strip
  window.addEventListener('load', () => setTimeout(() => { const a = document.querySelector('.tabs .tab.active'); if (a) a.scrollIntoView({ inline: 'center', block: 'nearest' }); }, 300));
  fetch('data/team_futures.json', { cache: 'no-store' }).then(r => r.json()).then(d => {
    if (d.season !== 2026) return; // not a finished season we've labelled: hide until the 2027 projections run
    const teams = Object.values(d.teams || {}).filter(t => t.composite && t.composite.wins != null && t.composite.losses != null)
      .sort((a, b) => b.composite.wins - a.composite.wins);
    if (!teams.length) return;
    const items = teams.map(t => {
      const w = Math.round(t.composite.wins), l = Math.round(t.composite.losses);
      return { st: t.division || '', lines: [[t.abbr, w + '-' + l], ['Win pct', (w / (w + l)).toFixed(3).replace(/^0/, '')]] };
    });
    const strip = PK.mount(document.querySelector('.pk-mast'), PK.strip('2026 final', items), 'after');
    strip.setAttribute('aria-label', '2026 final regular-season records. 2027 projections are not out yet.');
    strip.title = '2026 final regular-season records (not 2027 projections; those come after the 2027 run)';
    // team-color piping on each box
    strip.querySelectorAll('.pk-score').forEach((el, i) => { const c = PK.MLB[teams[i].abbr]; if (c) el.style.borderTop = `4px solid ${c[0]}`; });
  }).catch(() => {});
})();
