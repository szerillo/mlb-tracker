/* PORTAL KIT v1 helpers (Dec 8 2026). Plain JS, no build. Pairs with portal.css + pk-icons.js.
   PK.mast({...})  -> masthead HTML (utility bar, 90s wordmark, tagline, team stripes)
   PK.strip(label, items) -> score strip HTML; item = {st, href, lines:[[label, value, cls]]}. Every value needs a unit.
   PK.chip(abbr, c1, c2) -> team-color chip HTML.   PK.MLB[abbr] -> [primary, secondary].
   PK.mount(el, html, where) -> insert HTML ('before' | 'after' | 'prepend').                                    */
(function () {
  const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
  const today = () => new Date().toLocaleDateString('en-US', { weekday: 'short', month: 'short', day: 'numeric', year: 'numeric', timeZone: 'America/New_York' });
  const PK = {
    esc,
    mast({ word, em = '', tagline = '', href = './', util = [], icon = '' }) {
      return `<header class="pk-mast" data-pk="mast">
  <div class="pk-util"><div class="pk-wrap">${util.map(([t, h]) => `<a href="${esc(h)}">${esc(t)}</a>`).join('')}<span class="pk-date">${today()}</span></div></div>
  <div class="pk-wrap pk-logo-row">
    <a class="pk-logo" href="${esc(href)}">${icon}<span class="pk-word"><span>${esc(word)}${em ? `<em>${esc(em)}</em>` : ''}</span></span></a>
    ${tagline ? `<span class="pk-tagline">${esc(tagline)}</span>` : ''}
  </div>
  <div class="pk-stripes"></div>
</header>`;
    },
    strip(label, items) {
      const box = it => { const tag = it.href ? 'a' : 'div';
        return `<${tag} class="pk-score"${it.href ? ` href="${esc(it.href)}"` : ''}><span class="pk-st">${esc(it.st)}</span>${it.lines.map(([l, v, c]) => `<span class="pk-ln"><b>${esc(l)}</b><span${c ? ` class="${c}"` : ''}>${esc(v)}</span></span>`).join('')}</${tag}>`; };
      return `<nav class="pk-strip" data-pk="strip" aria-label="${esc(label)}"><span class="pk-strip-label">${esc(label)}</span>${items.map(box).join('')}</nav>`;
    },
    chip(abbr, c1, c2) { return `<span class="pk-chip" style="--c1:${c1};--c2:${c2}"><i></i><b>${esc(abbr)}</b></span>`; },
    mount(el, html, where = 'before') {
      if (!el) return null; const t = document.createElement('template'); t.innerHTML = html.trim(); const n = t.content.firstElementChild;
      if (where === 'before') el.parentNode.insertBefore(n, el); else if (where === 'after') el.parentNode.insertBefore(n, el.nextSibling); else el.insertBefore(n, el.firstChild);
      return n;
    },
    MLB: { ARI: ['#a71930', '#e3d4ad'], ATL: ['#ce1141', '#13274f'], BAL: ['#df4601', '#000000'], BOS: ['#bd3039', '#0c2340'], CHC: ['#0e3386', '#cc3433'], CWS: ['#27251f', '#c4ced4'], CIN: ['#c6011f', '#000000'], CLE: ['#00385d', '#e50022'], COL: ['#333366', '#c4ced4'], DET: ['#0c2340', '#fa4616'], HOU: ['#002d62', '#eb6e1f'], KC: ['#004687', '#bd9b60'], LAA: ['#ba0021', '#003263'], LAD: ['#005a9c', '#ef3e42'], MIA: ['#00a3e0', '#ef3340'], MIL: ['#12284b', '#ffc52f'], MIN: ['#002b5c', '#d31145'], NYM: ['#002d72', '#ff5910'], NYY: ['#0c2340', '#c4ced3'], ATH: ['#003831', '#efb21e'], OAK: ['#003831', '#efb21e'], PHI: ['#e81828', '#002d72'], PIT: ['#27251f', '#fdb827'], SD: ['#2f241d', '#ffc425'], SF: ['#fd5a1e', '#27251f'], SEA: ['#0c2c56', '#005c5c'], STL: ['#c41e3a', '#0c2340'], TB: ['#092c5c', '#8fbce6'], TEX: ['#003278', '#c0111f'], TOR: ['#134a8e', '#1d2d5c'], WSH: ['#ab0003', '#14225a'] },
  };
  window.PK = PK;
})();
