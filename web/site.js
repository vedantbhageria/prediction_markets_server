/* Shared by every page: the market search boxes, the market picker, and the
   sum of several lines (its numbers, and its panel on the classic charts). */
(function () {
  'use strict';
  function esc(t) { return String(t == null ? '' : t).replace(/[&<>"]/g, function (c) {
    return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); }
  function big(n) { return n >= 1e6 ? (n / 1e6).toFixed(1) + 'M' : n >= 1e3 ? (n / 1e3).toFixed(1) + 'k' : String(Math.round(n || 0)); }
  function pct(v) { return v == null ? '&ndash;' : (v * 100).toFixed(v < 0.1 || v > 0.9 ? 1 : 0); }
  function badge(v) { return '<span class="vb ' + (v === 'poly' ? 'p">P' : 'k">K') + '</span>'; }
  function closes(sec) {
    if (!sec) return '&ndash;';
    var d = sec - Date.now() / 1000;
    if (d <= 0) return 'closing';
    if (d < 3600) return Math.max(1, Math.round(d / 60)) + ' min';
    if (d < 86400) return Math.round(d / 3600) + ' h';
    if (d < 60 * 86400) return Math.round(d / 86400) + ' d';
    return new Date(sec * 1000).toLocaleDateString(undefined, {month: 'short', year: 'numeric'});
  }
  function ask(q, o, signal) {
    var u = '/markets/find?q=' + encodeURIComponent(q) + '&limit=' + (o.limit || 50) + '&offset=' + (o.offset || 0) +
      (o.venue ? '&venue=' + o.venue : '') + (o.topics ? '&topics=1' : '');
    return fetch(u, {signal: signal}).then(function (r) {
      if (!r.ok) throw new Error('the search did not answer (' + r.status + ')');
      return r.json(); });
  }
  function title(m) { return esc(m.title) + (m.sub ? ' <i>' + esc(m.sub) + '</i>' : ''); }

  // ---- a search box with its drop-down ----------------------------------------
  // o: {pick(m), href(m), all(q)}. Every match can be reached: the first 40
  // here, the rest from the last row (the picker, or `all`).
  function box(input, list, o) {
    if (!input || !list) return;
    var timer = null, ctl = null, rows = [], at = -1, shown = '', waiting = false;
    function hide() { list.style.display = 'none'; at = -1; }
    function links() { return list.querySelectorAll('a[data-i]'); }
    function mark(i) {
      var a = links(); if (!a.length) return;
      at = (i + a.length) % a.length;
      a.forEach(function (x, k) { x.classList.toggle('on', k === at); });
      a[at].scrollIntoView({block: 'nearest'});
    }
    function go(m) { hide(); input.blur(); if (o.pick) { input.value = ''; o.pick(m); } else location.href = o.href(m); }
    function more(q) { hide(); if (o.all) o.all(q); else pick({q: q, single: true, done: function (l) { go(l[0]); }}); }
    function run() {
      var q = input.value.trim();
      if (q.length < 2) { hide(); return; }
      if (ctl) ctl.abort();
      ctl = new AbortController();
      ask(q, {limit: 40}, ctl.signal).then(function (d) {
        rows = d.rows; at = -1; shown = q;
        if (waiting) { waiting = false; if (rows.length) { go(rows[0]); return; } }
        list.innerHTML = (rows.length ? '' : '<span class="none">nothing open matches &ldquo;' + esc(q) + '&rdquo;</span>') +
          rows.map(function (m, i) {
            return '<a href="' + esc(o.href ? o.href(m) : '#') + '" data-i="' + i + '">' + badge(m.venue) + title(m) +
              '<small>' + (m.bid != null || m.ask != null ? pct(m.bid) + ' / ' + pct(m.ask) + ' &middot; ' : '') +
              (m.open === false ? 'closed' : big(m.v24) + ' today &middot; closes ' + closes(m.closes)) + '</small></a>'; }).join('') +
          (d.total > rows.length ? '<a href="#" class="all" data-all="1">all ' + d.total.toLocaleString() + ' matches &rarr;</a>' : '');
        list.style.display = 'block';
      }).catch(function (e) { if (e.name !== 'AbortError') { list.innerHTML = '<span class="none">' + esc(e.message) + '</span>'; list.style.display = 'block'; } });
    }
    input.addEventListener('input', function () { waiting = false; clearTimeout(timer); timer = setTimeout(run, 160); });
    input.addEventListener('focus', function () { if (shown && shown === input.value.trim()) list.style.display = 'block'; });
    input.addEventListener('keydown', function (e) {
      if (e.key === 'ArrowDown') { e.preventDefault(); mark(at + 1); }
      else if (e.key === 'ArrowUp') { e.preventDefault(); mark(at - 1); }
      else if (e.key === 'Escape') hide();
      else if (e.key === 'Enter') {
        e.preventDefault();
        if (input.value.trim().length < 2) return;
        if (shown !== input.value.trim()) { waiting = true; clearTimeout(timer); run(); return; }
        if (at >= 0) go(rows[at]); else if (rows.length) go(rows[0]);
      }
    });
    list.addEventListener('click', function (e) {
      var a = e.target.closest('a'); if (!a) return;
      if (a.getAttribute('data-all')) { e.preventDefault(); more(shown); return; }
      if (e.ctrlKey || e.metaKey || e.shiftKey) return;
      e.preventDefault(); go(rows[+a.getAttribute('data-i')]);
    });
    document.addEventListener('click', function (e) { if (!input.parentNode.contains(e.target)) hide(); });
  }

  // ---- the picker --------------------------------------------------------------
  // o: {title, q, single, have: [ids], max, button, done([m])}. One dialog,
  // made when first wanted.
  var dlg = null, st = null;
  function make() {
    dlg = document.createElement('dialog');
    dlg.className = 'pk';
    dlg.innerHTML = '<form method="dialog" class="pk-head"><b id="pk-t"></b><button class="icob" value="x" aria-label="Close">&times;</button></form>' +
      '<div class="pk-bar"><input id="pk-q" type="search" placeholder="tennis, NBA, Bitcoin, a player, a ticker&hellip;" autocomplete="off" aria-label="Search markets">' +
      '<span class="seg" id="pk-v"><button data-v="" class="on">All</button><button data-v="kalshi">Kalshi</button><button data-v="poly">Polymarket</button></span></div>' +
      '<div class="pk-topics" id="pk-topics"></div>' +
      '<div class="pk-list" id="pk-list"><table class="gt"><thead><tr><th class="l">market</th><th>bid / ask</th><th>traded today</th><th>closes</th><th></th></tr></thead><tbody></tbody></table><p id="pk-more"></p></div>' +
      '<div class="pk-foot"><span id="pk-n"></span><span class="grow"></span><span id="pk-sel"></span><button class="go" id="pk-go"></button></div>';
    document.body.appendChild(dlg);
    var q = dlg.querySelector('#pk-q'), timer = null;
    q.addEventListener('input', function () { clearTimeout(timer); timer = setTimeout(fresh, 160); });
    q.addEventListener('keydown', function (e) {
      if (e.key !== 'Enter') return;
      e.preventDefault();
      if (st.rows.length && st.asked === q.value.trim()) choose(0);
    });
    dlg.querySelector('#pk-v').addEventListener('click', function (e) {
      var b = e.target.closest('button'); if (!b) return;
      st.venue = b.getAttribute('data-v');
      dlg.querySelectorAll('#pk-v button').forEach(function (x) { x.classList.toggle('on', x === b); });
      fresh();
    });
    dlg.querySelector('#pk-topics').addEventListener('click', function (e) {
      var b = e.target.closest('button'); if (!b) return;
      q.value = q.value.trim().toLowerCase() === b.textContent.toLowerCase() ? '' : b.textContent; fresh();
    });
    dlg.querySelector('tbody').addEventListener('click', function (e) {
      var tr = e.target.closest('tr[data-i]'); if (tr) choose(+tr.getAttribute('data-i')); });
    dlg.querySelector('#pk-list').addEventListener('scroll', function () {
      if (this.scrollTop + this.clientHeight > this.scrollHeight - 240) next(); });
    dlg.querySelector('#pk-sel').addEventListener('click', function (e) {
      var b = e.target.closest('button'); if (!b) return;
      st.chosen.splice(+b.getAttribute('data-k'), 1); rows(); foot(); });
    dlg.querySelector('#pk-go').addEventListener('click', finish);
    dlg.addEventListener('click', function (e) { if (e.target === dlg) dlg.close(); });
  }
  function pick(o) {
    if (!dlg) make();
    st = {o: o, venue: '', rows: [], total: 0, chosen: [], asked: null, busy: false, turn: 0};
    dlg.querySelector('#pk-t').textContent = o.title || 'Choose a market';
    dlg.querySelector('#pk-q').value = o.q || '';
    dlg.querySelectorAll('#pk-v button').forEach(function (x) { x.classList.toggle('on', !x.getAttribute('data-v')); });
    dlg.showModal();
    dlg.querySelector('#pk-q').focus();
    fresh(true);
  }
  function fresh(first) {
    var q = dlg.querySelector('#pk-q').value.trim(), turn = ++st.turn, s = st;
    s.busy = true;
    ask(q, {limit: 60, venue: s.venue, topics: first}).then(function (d) {
      if (s !== st || turn !== st.turn) return;
      s.busy = false; s.rows = d.rows; s.total = d.total; s.asked = q; s.counts = d;
      if (d.topics) dlg.querySelector('#pk-topics').innerHTML = d.topics.map(function (t) { return '<button type="button">' + esc(t) + '</button>'; }).join('');
      dlg.querySelectorAll('#pk-topics button').forEach(function (b) { b.classList.toggle('on', b.textContent.toLowerCase() === q.toLowerCase()); });
      dlg.querySelector('#pk-list').scrollTop = 0;
      rows(); foot();
    }).catch(function (e) { if (s === st && turn === st.turn) { s.busy = false; dlg.querySelector('#pk-more').textContent = e.message; } });
  }
  function next() {
    if (st.busy || st.rows.length >= st.total) return;
    var turn = st.turn, s = st;
    s.busy = true;
    ask(s.asked, {limit: 60, offset: s.rows.length, venue: s.venue}).then(function (d) {
      if (s !== st || turn !== st.turn) return;
      s.busy = false; s.rows = s.rows.concat(d.rows); rows(); foot();
    }).catch(function () { if (s === st) s.busy = false; });
  }
  function has(id) { return (st.o.have || []).indexOf(id) >= 0; }
  function chosen(id) { for (var i = 0; i < st.chosen.length; i++) if (st.chosen[i].id === id) return i; return -1; }
  function rows() {
    dlg.querySelector('tbody').innerHTML = st.rows.map(function (m, i) {
      var on = chosen(m.id) >= 0, had = has(m.id);
      return '<tr data-i="' + i + '" class="' + (on ? 'on' : had ? 'had' : '') + '" title="' + esc(m.id) + '"><td class="l">' + badge(m.venue) + title(m) + '</td><td>' +
        pct(m.bid) + ' / ' + pct(m.ask) + '</td><td>' + (m.open === false ? 'closed' : big(m.v24) + (m.venue === 'poly' ? ' $' : '')) + '</td><td>' + closes(m.closes) +
        '</td><td class="a">' + (had ? 'shown' : on ? '&#10003;' : st.o.single ? '' : '+') + '</td></tr>'; }).join('');
    dlg.querySelector('#pk-more').textContent = !st.rows.length ? 'Nothing open matches.' : st.rows.length < st.total ? 'scroll for more' : '';
  }
  function foot() {
    var c = st.counts || {};
    dlg.querySelector('#pk-n').textContent = st.total.toLocaleString() + ' open market' + (st.total === 1 ? '' : 's') +
      (c.kalshi != null && !st.venue ? ' (' + c.kalshi.toLocaleString() + ' Kalshi, ' + c.poly.toLocaleString() + ' Polymarket)' : '');
    dlg.querySelector('#pk-sel').innerHTML = st.chosen.map(function (m, k) {
      return '<button type="button" data-k="' + k + '" title="take it off again">' + badge(m.venue) + esc((m.sub || m.title).slice(0, 24)) + ' &times;</button>'; }).join('');
    var go = dlg.querySelector('#pk-go');
    go.style.display = st.o.single ? 'none' : '';
    go.disabled = !st.chosen.length;
    go.textContent = (st.o.button || 'Add') + (st.chosen.length ? ' (' + st.chosen.length + ')' : '');
  }
  function choose(i) {
    var m = st.rows[i];
    if (!m || has(m.id)) return;
    if (st.o.single) { st.chosen = [m]; finish(); return; }
    var k = chosen(m.id);
    if (k >= 0) st.chosen.splice(k, 1);
    else if (st.chosen.length < (st.o.max || 1)) st.chosen.push(m);
    else { dlg.querySelector('#pk-n').textContent = 'no room for more than ' + st.o.max + ': take one off first'; return; }
    rows(); foot();
  }
  function finish() { if (!st.chosen.length) return; var l = st.chosen, o = st.o; dlg.close(); o.done(l); }

  // ---- the sum of several lines ---------------------------------------------
  // lists: [[t, v]...] each, in time order, a value holding until the next (null:
  // none from here on). The sum wherever every one has a value; null where one stops.
  function join(lists) {
    var at = lists.map(function () { return -1; }), out = [], seen = {}, ts = [];
    lists.forEach(function (l) { l.forEach(function (p) { if (!seen[p[0]]) { seen[p[0]] = 1; ts.push(p[0]); } }); });
    ts.sort(function (a, b) { return a - b; });
    ts.forEach(function (t) {
      var s = 0, all = lists.length > 0;
      lists.forEach(function (l, i) {
        while (at[i] + 1 < l.length && l[at[i] + 1][0] <= t) at[i]++;
        if (at[i] < 0 || l[at[i]][1] == null) all = false; else s += l[at[i]][1];
      });
      if (all) out.push([t, Math.round(s * 1e6) / 1e6]);
      else if (out.length && out[out.length - 1][1] != null) out.push([t, null]);
    });
    return out;
  }
  // Its latest, lowest and highest, and the share of the time it was more than `limit` from 1.
  function numbers(pts, end, limit) {
    var lo = Infinity, hi = -Infinity, off = 0, span = 0, v = null;
    pts.forEach(function (p, i) {
      if (p[1] == null) return;
      v = p[1];
      lo = Math.min(lo, p[1]); hi = Math.max(hi, p[1]);
      var d = Math.max(0, (i + 1 < pts.length ? pts[i + 1][0] : end) - p[0]);
      span += d; if (Math.abs(p[1] - 1) > limit + 1e-9) off += d;
    });
    // Nothing to say of now when the last word is that a price is missing.
    if (v == null || pts[pts.length - 1][1] == null) return null;
    return {v: v, dev: v - 1, lo: lo, hi: hi, off: span > 0 ? off / span : (Math.abs(v - 1) > limit + 1e-9 ? 1 : 0), now: Math.abs(v - 1) > limit + 1e-9};
  }
  function signed(d) { var x = (d * 100).toFixed(1); return (d >= 0.0005 ? '+' : '') + (x === '-0.0' ? '0.0' : x); }
  function line(n, limit, ticked, mid) {
    if (ticked < 2) return '<span class="sm-none">tick &Sigma; on two markets or more</span>';
    if (!n) return '<span class="sm-none">no sum now: ' + (mid ? 'a ticked market has no bid or no ask' : 'a ticked market has not traded since it was followed') + '</span>';
    return '<span class="sm-v' + (n.now ? ' off' : '') + '">' + n.v.toFixed(3) + '</span><span class="sm-d ' + (n.now ? 'off' : '') + '">' + signed(n.dev) + ' from 1</span>' +
      '<span>low <b>' + n.lo.toFixed(3) + '</b></span><span>high <b>' + n.hi.toFixed(3) + '</b></span>' +
      '<span>outside &plusmn;' + (limit * 100).toFixed(1) + ' <b>' + Math.round(n.off * 100) + '%</b> of the time</span>';
  }
  var OVER = '#d97706', UNDER = '#1a9c5b';
  function reach(pts, limit) { var d = Math.max(limit * 1.25, 0.01); pts.forEach(function (p) { if (p[1] != null) d = Math.max(d, Math.abs(p[1] - 1)); }); return d * 1.08; }
  // The panel on a canvas: always centred on 1. g: {left, top, w, h}; X(t); css(name).
  function panel(ctx, g, pts, X, end, limit, css) {
    var d = reach(pts, limit);
    function Y(v) { return g.top + (1 + d - v) / (2 * d) * g.h; }
    ctx.save();
    ctx.font = '11px system-ui'; ctx.textAlign = 'right';
    [[1 + d, 0], [1 + limit, 1], [1, 2], [1 - limit, 1], [1 - d, 0]].forEach(function (r) {
      var y = Math.round(Y(r[0])) + 0.5;
      ctx.strokeStyle = r[1] === 2 ? css('--muted') : css('--line2'); ctx.setLineDash(r[1] === 1 ? [3, 4] : []);
      if (r[1] === 1) ctx.strokeStyle = css('--faint');
      ctx.beginPath(); ctx.moveTo(g.left, y); ctx.lineTo(g.left + g.w, y); ctx.stroke();
      ctx.fillStyle = css(r[1] === 2 ? '--ink' : '--faint');
      if (r[1] !== 1 || Math.abs(Y(r[0]) - Y(1)) > 14 && Math.abs(Y(r[0]) - Y(r[0] > 1 ? 1 + d : 1 - d)) > 12) ctx.fillText(r[0].toFixed(r[1] === 2 ? 2 : 3), g.left - 6, y + 3.5);
    });
    ctx.setLineDash([]);
    ctx.beginPath(); ctx.rect(g.left, g.top, g.w, g.h); ctx.clip();
    if (pts.length) {
      var y1 = Y(1);
      pts.forEach(function (p, i) {
        if (p[1] == null) return;
        var x0 = X(p[0]), x1 = X(i + 1 < pts.length ? pts[i + 1][0] : end), y = Y(p[1]);
        if (x1 < g.left || x0 > g.left + g.w) return;
        ctx.globalAlpha = Math.abs(p[1] - 1) > limit + 1e-9 ? 0.42 : 0.16; ctx.fillStyle = p[1] >= 1 ? OVER : UNDER;
        ctx.fillRect(x0, Math.min(y, y1), Math.max(0.5, x1 - x0), Math.abs(y - y1));
      });
      ctx.globalAlpha = 1; ctx.strokeStyle = css('--ink'); ctx.lineWidth = g.h > 200 ? 2 : 1.2; ctx.beginPath();
      pts.forEach(function (p, i) {
        var x = X(p[0]), was = i ? pts[i - 1][1] : null;
        if (was != null) ctx.lineTo(x, Y(was));
        if (p[1] != null) { if (was != null) ctx.lineTo(x, Y(p[1])); else ctx.moveTo(x, Y(p[1])); }
      });
      var tail = pts[pts.length - 1][1];
      if (tail != null) ctx.lineTo(X(end), Y(tail));
      ctx.stroke(); ctx.lineWidth = 1;
    }
    ctx.restore();
    ctx.fillStyle = css('--faint'); ctx.textAlign = 'left'; ctx.font = '11px system-ui'; ctx.fillText('sum', g.left + 5, g.top + 12);
  }
  // Whether the sum is shown, and its limit in points: the same on Live and Charts, kept in the browser.
  function pref() {
    var on = true, limit = 2, basis = 'ltp', big = false;
    try { big = localStorage.getItem('pm-sum-big') === 'on'; basis = localStorage.getItem('pm-sum-basis') === 'mid' ? 'mid' : 'ltp'; on = localStorage.getItem('pm-sum') !== 'off'; limit = parseFloat(localStorage.getItem('pm-sum-limit')); } catch (e) {}
    return {on: on, big: big, basis: basis, limit: (limit > 0 && limit <= 50 ? limit : 2) / 100};
  }
  function save(p) { try { localStorage.setItem('pm-sum-big', p.big ? 'on' : 'off'); localStorage.setItem('pm-sum', p.on ? 'on' : 'off'); localStorage.setItem('pm-sum-basis', p.basis); localStorage.setItem('pm-sum-limit', String(+(p.limit * 100).toFixed(2))); } catch (e) {} }
  // live: the middles can be had (bids and asks are known only while a market is watched).
  function controls(live) {
    var p = pref(), basis = live ? p.basis : 'ltp';
    return '<span class="seg"><button type="button" id="sumon" class="' + (p.on ? 'on' : '') + '" title="the ticked lines added up, around 1">&Sigma; sum</button></span>' +
      '<span class="seg" id="sumbasis"><button type="button" data-b="ltp" class="' + (basis === 'ltp' ? 'on' : '') + '" title="the last traded price of each, added up">LTP</button>' +
      '<button type="button" data-b="mid" class="' + (basis === 'mid' ? 'on' : '') + '"' + (live ? ' title="the middle of each one&rsquo;s best bid and ask, added up"' :
        ' disabled title="only on Live: past bids and asks are not kept, so history has trade prices only"') + '>Midpoint</button></span>' +
      '<label title="marked when the sum is further than this from 1">limit &plusmn;<input id="sumlim" type="number" min="0.1" max="50" step="0.1" value="' + +(p.limit * 100).toFixed(2) + '" style="width:58px">pts</label>';
  }
  // Its share of the chart: a strip under the prices, or most of it once clicked.
  function height(p, h) { return !p.on ? 0 : p.big ? Math.round(h * 0.66) : Math.max(90, Math.round(h * 0.27)); }
  var changed = null;
  function shown(p) {
    var d = document.documentElement.classList, b = document.getElementById('sumbar');
    d.toggle('sumon', p.on); d.toggle('sumbig', p.on && p.big);
    if (!b) return;
    if (!p.on) { b.removeAttribute('role'); b.removeAttribute('tabindex'); b.removeAttribute('aria-pressed'); b.title = ''; return; }
    b.setAttribute('role', 'button'); b.tabIndex = 0; b.setAttribute('aria-pressed', String(p.big));
    b.title = p.big ? 'click to shrink the sum again' : 'click to enlarge the sum';
  }
  function flip() { var p = pref(); if (!p.on || !changed) return; p.big = !p.big; save(p); changed(p); }
  document.addEventListener('click', function (e) { if (e.target.closest && e.target.closest('#sumbar') && !String(window.getSelection())) flip(); });
  document.addEventListener('keydown', function (e) {
    if ((e.key === 'Enter' || e.key === ' ') && e.target.id === 'sumbar') { e.preventDefault(); flip(); } });
  // A click (not a drag) on a canvas where inside(x, y) says the sum is drawn.
  function clickable(cv, inside) {
    var at = null;
    function hit(e) { var r = cv.getBoundingClientRect(); return inside(e.clientX - r.left, e.clientY - r.top); }
    cv.addEventListener('mousedown', function (e) { at = e.button === 0 && hit(e) ? [e.clientX, e.clientY] : null; });
    cv.addEventListener('click', function (e) {
      if (at && Math.abs(e.clientX - at[0]) + Math.abs(e.clientY - at[1]) < 5) flip();
      at = null;
    });
    cv.addEventListener('mousemove', function (e) { if (!e.buttons) cv.style.cursor = hit(e) ? 'pointer' : ''; });
  }
  function wire(mine) {
    function change(p) { shown(p); mine(p); }
    changed = change;
    shown(pref());
    var b = document.getElementById('sumon'), l = document.getElementById('sumlim');
    var s = document.getElementById('sumbasis');
    if (s) s.addEventListener('click', function (e) {
      var k = e.target.closest('button'); if (!k || k.disabled) return;
      var p = pref(); p.basis = k.getAttribute('data-b'); save(p);
      s.querySelectorAll('button').forEach(function (x) { x.classList.toggle('on', x === k); });
      change(p);
    });
    if (b) b.addEventListener('click', function () { var p = pref(); p.on = !p.on; save(p); b.classList.toggle('on', p.on); change(p); });
    if (l) l.addEventListener('input', function () { var v = parseFloat(l.value); if (!(v > 0 && v <= 50)) return; var p = pref(); p.limit = v / 100; save(p); change(p); });
  }

  window.PM = {box: box, pick: pick, esc: esc, badge: badge, big: big,
               sum: {join: join, numbers: numbers, line: line, panel: panel, reach: reach, pref: pref, controls: controls, wire: wire, height: height, flip: flip, shown: shown, clickable: clickable, OVER: OVER, UNDER: UNDER}};
  document.addEventListener('DOMContentLoaded', function () {
    box(document.getElementById('pm-q'), document.getElementById('pm-sugg'),
        {href: function (m) { return '/visualise?ticker=' + encodeURIComponent(m.id); }});
  });
})();
