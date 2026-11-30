/* The TradingView-style charts of the Live and Charts pages, drawn with
   TradingView Lightweight Charts (web/lightweight-charts.js, Apache 2.0; its
   logo on the chart is the credit it asks for). Loaded only when a page shows
   one. Nothing here asks for data: the pages hand it what they already have. */
(function () {
  'use strict';
  var L = window.LightweightCharts, UP = '#1a9c5b', DOWN = '#cc3d3d';
  var BAND = {down: 'rgba(214, 64, 58, 0.22)', filling: 'rgba(217, 164, 0, 0.20)', unwatched: 'rgba(128, 128, 128, 0.07)'};
  function C(n) { return getComputedStyle(document.documentElement).getPropertyValue(n).trim(); }
  function pad(n) { return (n < 10 ? '0' : '') + n; }
  function P(v) { var p = v * 100; return p.toFixed(p < 1 ? 2 : 1) + '%'; }
  function fmt(n) { return n >= 1e6 ? (n / 1e6).toFixed(1) + 'M' : n >= 1e3 ? (n / 1e3).toFixed(1) + 'k' : n.toFixed(n < 10 ? 2 : 0); }
  function esc(t) { return String(t == null ? '' : t).replace(/[&<>"]/g, function (c) {
    return {'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]; }); }
  // The library's times are UTC; the page's are the viewer's own.
  function local(sec, secs) {
    var d = new Date(sec * 1000);
    return pad(d.getHours()) + ':' + pad(d.getMinutes()) + (secs ? ':' + pad(d.getSeconds()) : '');
  }
  function date(sec) { var d = new Date(sec * 1000); return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate()); }

  function look() {
    return {layout: {background: {type: 'solid', color: C('--bg')}, textColor: C('--muted'), fontSize: 11,
                     attributionLogo: true, panes: {separatorColor: C('--line')}},
            grid: {vertLines: {color: C('--line2')}, horzLines: {color: C('--line2')}},
            rightPriceScale: {borderColor: C('--line')},
            crosshair: {mode: 0}};
  }
  function make(el, secs, dated) {
    var opts = look();
    opts.autoSize = true;
    opts.timeScale = {borderColor: C('--line'), timeVisible: true, secondsVisible: secs, rightOffset: 2,
      shiftVisibleRangeOnNewBar: false,              // live() moves it on itself
      tickMarkFormatter: function (t, kind) {
        var d = new Date(t * 1000);
        return kind <= 2 ? date(t).slice(kind === 0 ? 0 : 5, kind === 0 ? 4 : 10) : local(t, secs && kind === 4); }};
    opts.localization = {timeFormatter: function (t) { return (dated ? date(t) + ' ' : '') + local(t, secs); }};
    return L.createChart(el, opts);
  }
  // The axis leaves room past 0 and 100%, where there are no prices to label.
  var PRICE = {type: 'custom', minMove: 0.0001, formatter: function (v) { return v < -1e-9 || v > 1 + 1e-9 ? '' : P(v); }};
  function candles(chart) {
    return chart.addSeries(L.CandlestickSeries, {upColor: UP, downColor: DOWN, borderVisible: false,
      wickUpColor: UP, wickDownColor: DOWN, priceFormat: PRICE});
  }
  function volume(chart) {
    var s = chart.addSeries(L.HistogramSeries, {priceScaleId: 'vol', color: C('--accent-line'), lastValueVisible: false,
      priceLineVisible: false, priceFormat: {type: 'custom', minMove: 0.01, formatter: fmt}});
    chart.priceScale('vol').applyOptions({scaleMargins: {top: 0.84, bottom: 0}});
    chart.priceScale('right').applyOptions({scaleMargins: {top: 0.08, bottom: 0.2}});
    return s;
  }
  function line(chart, color, more, pane) {
    var o = {color: color, lineWidth: 1, priceFormat: PRICE, priceLineVisible: false, crosshairMarkerVisible: false};
    for (var k in more || {}) o[k] = more[k];
    return chart.addSeries(L.LineSeries, o, pane || 0);
  }
  // The sum, always centred on 1: amber above, green below, dashed at the limit.
  function sumSeries(chart, limit, pane) {
    var Q = window.PM.sum, lim = {v: limit}, marks = [];
    var s = chart.addSeries(L.BaselineSeries, {baseValue: {type: 'price', price: 1}, lineWidth: 2, lineType: 1, priceLineVisible: false,
      topLineColor: Q.OVER, topFillColor1: 'rgba(217,119,6,0.34)', topFillColor2: 'rgba(217,119,6,0.06)',
      bottomLineColor: Q.UNDER, bottomFillColor1: 'rgba(26,156,91,0.06)', bottomFillColor2: 'rgba(26,156,91,0.34)',
      priceFormat: {type: 'custom', minMove: 0.001, formatter: function (v) { return v.toFixed(3); }},
      autoscaleInfoProvider: function (own) {
        var r = own(), d = Math.max(lim.v * 1.25, 0.01);
        if (r && r.priceRange) d = Math.max(d, Math.abs(r.priceRange.maxValue - 1), Math.abs(r.priceRange.minValue - 1));
        return {priceRange: {minValue: 1 - d, maxValue: 1 + d}};
      }}, pane);
    s.createPriceLine({price: 1, color: C('--muted'), lineWidth: 1, lineStyle: 0, axisLabelVisible: true, title: ''});
    function mark() {
      marks.forEach(function (m) { s.removePriceLine(m); });
      marks = [1 + lim.v, 1 - lim.v].map(function (v) {
        return s.createPriceLine({price: v, color: C('--faint'), lineWidth: 1, lineStyle: 2, axisLabelVisible: false}); });
    }
    mark();
    s.setLimit = function (v) { lim.v = v; mark(); s.applyOptions({}); };
    return s;
  }
  // The sum's pane as tall as asked; a click in it asks for the other size.
  function sized(chart, el, sum, p) {
    var pane = chart.panes()[1];
    if (!pane) return;
    pane.setHeight(window.PM.sum.height(p, el.clientHeight));
    sum.applyOptions({lineWidth: p.big ? 3 : 2});
  }
  function clicks(chart, has) {
    chart.subscribeClick(function (p) { if (has() && p && p.point && p.paneIndex === 1) window.PM.sum.flip(); });
  }
  function legend(el) {
    var d = document.createElement('div');
    d.className = 'tv-legend';
    el.appendChild(d);
    return d;
  }

  // ---- Live -------------------------------------------------------------
  // Every step from t0 to now has a place on the axis, traded or not, so a
  // quiet stretch is as wide as it lasted. What is drawn is kept: a tick only
  // touches the places that changed.
  // o: {ms, two, colors, bars(m, from) -> [[t, o, h, l, c, vol, n]], quotes(m, from) -> [{t, b, a}], gaps(now) -> [[a, b, kind]]}
  function live(el, o) {
    var chart = make(el, true, false), leg = legend(el), n = o.ms.length;
    var step = 5, t0 = 0, last = -1, basis = 'ltp', rows, main = [], vol = null, bid = null, ask = null, sum = null, gaps = [];
    if (o.two) {
      o.ms.forEach(function (m, i) { main.push(line(chart, C(o.colors[i]), {lineWidth: 2, lineType: 1})); });
      setSum(o.sum);
    } else {
      main.push(candles(chart));
      vol = volume(chart);
      bid = line(chart, UP, {lineStyle: 2, lineType: 1, lastValueVisible: false});
      ask = line(chart, DOWN, {lineStyle: 2, lineType: 1, lastValueVisible: false});
    }
    clicks(chart, function () { return !!sum; });
    // The red and amber stretches, behind everything.
    main[0].attachPrimitive({
      attached: function () {}, detached: function () {}, updateAllViews: function () {},
      paneViews: function () {
        return [{zOrder: function () { return 'bottom'; }, renderer: function () {
          return {draw: function (target) {
            target.useBitmapCoordinateSpace(function (s) {
              // The library only places whole bars (it answers 0 for 10.5): the rest is in between.
              var x0 = chart.timeScale().logicalToCoordinate(0), x1 = chart.timeScale().logicalToCoordinate(1);
              if (x0 === null || x1 === null) return;
              function X(sec) { return x0 + ((sec - t0) / step - 0.5) * (x1 - x0); }
              gaps.forEach(function (g) {
                var a = X(g[0]), b = X(g[1]);
                a = Math.max(0, a); b = Math.min(s.mediaSize.width, b);
                if (b <= a) return;
                s.context.fillStyle = BAND[g[2]] || BAND.filling;
                s.context.fillRect(a * s.horizontalPixelRatio, 0, Math.max(2, (b - a) * s.horizontalPixelRatio), s.bitmapSize.height);
              });
            });
          }};
        }}];
      }});

    function idx(t) { return Math.floor((t - t0) / step); }
    function at(i) { return t0 + i * step; }
    function dot(t, v) { return v == null ? {time: t} : {time: t, value: v}; }
    // No sum then: a place with nothing to see, as the library draws straight on over an empty one.
    var NONE = 'rgba(0,0,0,0)';
    function gone(t) { return {time: t, value: 1, topLineColor: NONE, topFillColor1: NONE, topFillColor2: NONE, bottomLineColor: NONE, bottomFillColor1: NONE, bottomFillColor2: NONE}; }
    // What each series shows at place i.
    function points(i) {
      var t = at(i), out = [];
      if (o.two) {
        rows.held.forEach(function (h) { out.push(dot(t, h[i])); });
        if (sum) { var tt = total(i); out.push(tt == null ? gone(t) : dot(t, tt)); }
      } else {
        var b = rows.bars[0][i];
        out.push(b ? {time: t, open: b[1], high: b[2], low: b[3], close: b[4],
                      color: b[4] === b[1] ? C('--faint') : undefined, wickColor: b[4] === b[1] ? C('--faint') : undefined} : {time: t});
        out.push(b ? {time: t, value: b[5]} : {time: t});
        out.push(dot(t, rows.bid[i])); out.push(dot(t, rows.ask[i]));
      }
      return out;
    }
    function series() { return o.two ? (sum ? main.concat([sum]) : main) : [main[0], vol, bid, ask]; }
    // The ticked lines added up, where every one has a price.
    function total(i) {
      var s = 0, n = 0, end = at(i + 1);
      for (var k = 0; k < o.ms.length; k++) {
        if (o.ms[k].insum === false) continue;
        var v = (basis === 'mid' ? rows.mid : rows.held)[k][i];
        if (v == null) return null;
        var heard = (basis === 'mid' ? rows.quoted : rows.traded)[k][i];      // not held on over a stretch not followed
        if (o.breaks(o.ms[k]).some(function (g) { return g[0] < end && heard < g[1] - 6; })) return null;
        s += v; n++;
      }
      return n > 1 ? s : null;
    }
    // p: {on, limit}. Draws again from the start on the next tick when it comes or goes.
    function setSum(p) {
      if (!o.two) return;
      basis = p.basis || 'ltp';
      if (p.on && !sum) {
        sum = sumSeries(chart, p.limit, 1);
        sized(chart, el, sum, p);
      } else if (!p.on && sum) { chart.removeSeries(sum); sum = null; }
      else if (sum) { sum.setLimit(p.limit); sized(chart, el, sum, p); }
      last = -1;
    }

    function draw(st) {
      var now = Date.now() / 1000, fresh = st.reset || st.step !== step || last < 0 || now - t0 > 5 * 3600;
      if (fresh) {
        step = st.step; t0 = Math.floor((now - 3600) / step) * step; last = -1;
        rows = {bars: o.ms.map(function () { return {}; }), held: o.ms.map(function () { return []; }), mid: o.ms.map(function () { return []; }),
                traded: o.ms.map(function () { return []; }), quoted: o.ms.map(function () { return []; }), bid: [], ask: []};
      }
      var end = idx(now), from = fresh ? 0 : Math.max(0, Math.min(last, end));
      // Trades and quotes that came since: back to the oldest place they touch.
      o.ms.forEach(function (m) {
        if (!fresh && m.dirty != null) from = Math.min(from, Math.max(0, idx(m.dirty)));
        m.dirty = null;
      });
      o.ms.forEach(function (m, k) {
        o.bars(m, at(from), step).forEach(function (b) { var i = idx(b[0]); if (i >= 0) rows.bars[k][i] = b; });
        if (!o.two) return;
        var v = from > 0 ? rows.held[k][from - 1] : null;
        var when = from > 0 ? rows.traded[k][from - 1] : null;
        for (var i = from; i <= end; i++) { var b = rows.bars[k][i]; if (b) { v = b[4]; when = b[0]; } rows.held[k][i] = v; rows.traded[k][i] = when; }
        // The middle of the best bid and ask as they stood at the end of each place.
        var qs = o.quotes(m, at(from)), j = 0, mid = from > 0 ? rows.mid[k][from - 1] : null, said = from > 0 ? rows.quoted[k][from - 1] : null;
        for (i = from; i <= end; i++) {
          while (j < qs.length && qs[j].t < at(i + 1)) { mid = qs[j].b != null && qs[j].a != null ? (qs[j].b + qs[j].a) / 2 : null; if (said == null || qs[j].t > said) said = qs[j].t; j++; }
          rows.mid[k][i] = mid; rows.quoted[k][i] = said;
        }
      });
      if (!o.two) {
        // Best bid and ask as they stood at the end of each place.
        var qs = o.quotes(o.ms[0], at(from)), j = 0, b = from > 0 ? rows.bid[from - 1] : null, a = from > 0 ? rows.ask[from - 1] : null;
        for (var i = from; i <= end; i++) {
          while (j < qs.length && qs[j].t < at(i + 1)) { b = qs[j].b; a = qs[j].a; j++; }
          rows.bid[i] = b; rows.ask[i] = a;
        }
      }
      gaps = o.gaps(now);
      var ss = series(), was = last;
      // Left to the library, it stops moving on for good once a line with no price yet
      // comes first (its empty place makes the next line's value no new bar).
      var keep = fresh ? null : view();
      if (fresh || end - from > 60) {
        var data = ss.map(function () { return []; });
        for (var p = 0; p <= end; p++) points(p).forEach(function (x, k) { data[k].push(x); });
        ss.forEach(function (s, k) { s.setData(data[k]); });
        if (!keep) show(st.win, end);
      } else {
        for (var q = from; q <= end; q++) points(q).forEach(function (x, k) { ss[k].update(x, q < last); });
      }
      var shown = any;                               // with nothing drawn there is no view to keep
      any = rows.bars.some(function (x) { return Object.keys(x).length > 0; }) || rows.bid[end] != null || rows.ask[end] != null || any && !fresh;
      if (keep && !shown) show(st.win, end);
      else if (keep && (end > was || end - from > 60)) {  // still following the newest: go on following
        var go = keep.to >= was ? end - was : 0;
        look_at({from: keep.from + go, to: keep.to + go});
      }
      win = st.win;
      last = end;
      behind();
      if (sum) {                                     // no label on the axis where there is no sum now
        var has = total(end) != null;
        if (sum.has !== has) { sum.has = has; sum.applyOptions({lastValueVisible: has}); }
      }
      if (!leg.over) label(null);
    }
    function show(w, end) {
      end = end == null ? last : end;
      win = w;
      look_at({from: end - w / step, to: end + 2});
    }
    // What is in view. The library moves only when it next paints: until then, what it was told.
    var told = null, before = null, any = false;
    function view() {
      var r = chart.timeScale().getVisibleLogicalRange();
      return told && (!r || before && r.from === before.from && r.to === before.to) ? told : r;
    }
    function look_at(r) {
      before = chart.timeScale().getVisibleLogicalRange();
      told = r;
      chart.timeScale().setVisibleLogicalRange(r);
    }
    // Moved back by hand: it stays there, with a way back to now.
    var now = document.createElement('button'), win = 900;
    now.type = 'button'; now.className = 'tv-now'; now.textContent = 'back to now'; now.style.display = 'none';
    now.addEventListener('click', function () { show(win); behind(); });
    el.appendChild(now);
    function behind() { var r = view(); now.style.display = any && r && last >= 0 && r.to < last ? '' : 'none'; return now.style.display === ''; }
    chart.timeScale().subscribeVisibleLogicalRangeChange(function () { behind(); });
    function label(i) {
      if (!rows) return;
      if (o.two) {
        var k = i == null ? last : i, tt = sum ? total(k) : null;
        leg.innerHTML = (i == null ? '' : local(at(k), true) + ' ') + o.ms.map(function (m, j) {
          var v = rows.held[j][k];
          return '<span style="color:' + C(o.colors[j]) + '">' + esc((m.sub || m.title).slice(0, 26)) + (m.inv ? ' (1 &minus; p)' : '') + ' <b>' + (v == null ? '&ndash;' : P(v)) + '</b></span>'; }).join(' &middot; ') +
          (tt != null ? ' &middot; sum <b>' + tt.toFixed(3) + '</b>' : '');
        return;
      }
      if (i == null) { for (i = last; i >= 0 && !rows.bars[0][i]; i--); }
      var b = rows.bars[0][i];
      leg.innerHTML = b ? local(b[0], true) + ' O <b>' + P(b[1]) + '</b> H <b>' + P(b[2]) + '</b> L <b>' + P(b[3]) + '</b> C <b>' + P(b[4]) +
        '</b> &middot; ' + b[6] + ' trades, <b>' + fmt(b[5]) + '</b>' : (i >= 0 ? local(at(i), true) + ' no trades' : 'no trades yet');
    }
    chart.subscribeCrosshairMove(function (p) {
      leg.over = !!(p && p.point && p.time != null);
      label(leg.over ? idx(p.time) : null);
    });
    return {draw: draw, show: show, setSum: setSum, behind: behind, theme: function () { chart.applyOptions(look()); if (vol) vol.applyOptions({color: C('--accent-line')}); },
            destroy: function () { chart.remove(); if (leg.parentNode) leg.parentNode.removeChild(leg); if (now.parentNode) now.parentNode.removeChild(now); }};
  }

  // ---- Charts: indicators ---------------------------------------------------
  function ema(bars, n) {
    var k = 2 / (n + 1), e = null, out = [];
    bars.forEach(function (b, i) {
      e = e === null ? b[4] : b[4] * k + e * (1 - k);
      out.push(i >= n - 1 ? e : null);
    });
    return out;
  }
  function boll(bars, n, w) {
    var mid = [], up = [], low = [];
    for (var i = 0; i < bars.length; i++) {
      if (i < n - 1) { mid.push(null); up.push(null); low.push(null); continue; }
      var s = 0, q = 0, j;
      for (j = i - n + 1; j <= i; j++) s += bars[j][4];
      s /= n;
      for (j = i - n + 1; j <= i; j++) q += (bars[j][4] - s) * (bars[j][4] - s);
      q = Math.sqrt(q / n);
      mid.push(s); up.push(s + w * q); low.push(s - w * q);
    }
    return [mid, up, low];
  }
  function vwap(bars) {                             // from the first bar shown on
    var pv = 0, v = 0;
    return bars.map(function (b) { pv += (b[2] + b[3] + b[4]) / 3 * b[5]; v += b[5]; return v > 0 ? pv / v : null; });
  }
  function rsi(bars, n) {                           // Wilder's
    var out = [], g = 0, l = 0;
    for (var i = 0; i < bars.length; i++) {
      if (!i) { out.push(null); continue; }
      var d = bars[i][4] - bars[i - 1][4], u = Math.max(d, 0), w = Math.max(-d, 0);
      if (i <= n) { g += u / n; l += w / n; } else { g = (g * (n - 1) + u) / n; l = (l * (n - 1) + w) / n; }
      out.push(i < n ? null : g + l === 0 ? 50 : 100 * g / (g + l));
    }
    return out;
  }
  var IND = [['ema9', 'EMA 9'], ['ema21', 'EMA 21'], ['vwap', 'VWAP'], ['boll', 'Bollinger 20, 2'], ['rsi', 'RSI 14']];

  // One market. bars: [[ms, o, h, l, c, vol]]; on: {ema9: true, ...}
  function one(el, bars, on) {
    var chart = make(el, false, true), leg = legend(el), main = candles(chart), vol = volume(chart), extra = [], by = {};
    var T = bars.map(function (b, i) { var t = Math.round(b[0] / 1000); by[t] = i; return t; });
    main.setData(bars.map(function (b, i) {
      var flat = b[4] === b[1] ? C('--faint') : undefined;
      return {time: T[i], open: b[1], high: b[2], low: b[3], close: b[4], color: flat, wickColor: flat}; }));
    vol.setData(bars.map(function (b, i) { return {time: T[i], value: b[5]}; }));
    function put(values, color, more, pane) {
      var s = line(chart, color, more, pane);
      s.setData(values.map(function (v, i) { return v == null ? {time: T[i]} : {time: T[i], value: v}; }));
      extra.push(s);
      return s;
    }
    function indicators(set) {
      extra.forEach(function (s) { chart.removeSeries(s); });
      extra = [];
      var quiet = {lastValueVisible: false};
      if (set.ema9) put(ema(bars, 9), '#2962ff', quiet);
      if (set.ema21) put(ema(bars, 21), '#ff9800', quiet);
      if (set.vwap) put(vwap(bars), '#9c27b0', quiet);
      if (set.boll) boll(bars, 20, 2).forEach(function (v, i) {
        put(v, '#7a8894', {lastValueVisible: false, lineStyle: i ? 0 : 2}); });
      if (set.rsi) {
        var r = put(rsi(bars, 14), '#7e57c2', {priceFormat: {type: 'custom', minMove: 0.1, formatter: function (v) { return v.toFixed(0); }}}, 1);
        [30, 70].forEach(function (v) { r.createPriceLine({price: v, color: C('--faint'), lineWidth: 1, lineStyle: 2, axisLabelVisible: false}); });
        if (chart.panes()[1]) chart.panes()[1].setHeight(90);
      }
    }
    function label(i) {
      var b = bars[i];
      leg.innerHTML = date(b[0] / 1000) + ' ' + local(b[0] / 1000) + ' O <b>' + P(b[1]) + '</b> H <b>' + P(b[2]) + '</b> L <b>' + P(b[3]) +
        '</b> C <b>' + P(b[4]) + '</b> vol <b>' + fmt(b[5]) + '</b>';
    }
    chart.subscribeCrosshairMove(function (p) {
      var i = p && p.point && p.time != null ? by[p.time] : undefined;
      label(i === undefined ? bars.length - 1 : i);
    });
    indicators(on || {});
    label(bars.length - 1);
    chart.timeScale().fitContent();
    return {draw: function () {}, theme: function () { chart.applyOptions(look()); vol.applyOptions({color: C('--accent-line')}); }, indicators: indicators,
            destroy: function () { chart.remove(); if (leg.parentNode) leg.parentNode.removeChild(leg); }};
  }

  // Several markets as lines. raw: [[[ms, v]...], ...]; names(i), invert(i), insum(i), colors, sum: {on, limit}.
  function lines(el, raw, o) {
    var chart = make(el, false, true), leg = legend(el), sum = null, pts = [], ss = raw.map(function (_, i) {
      return line(chart, C(o.colors[i]), {lineWidth: 2, lineType: 1, crosshairMarkerVisible: true}); });
    function val(i, v) { return o.invert(i) ? 1 - v : v; }
    function fill() {
      var lists = [];
      raw.forEach(function (p, i) {
        ss[i].setData(p.map(function (x) { return {time: Math.round(x[0] / 1000), value: val(i, x[1])}; }));
        if (o.insum(i)) lists.push(p.map(function (x) { return [x[0], val(i, x[1])]; }));
      });
      pts = lists.length > 1 ? window.PM.sum.join(lists) : [];
      if (sum) sum.setData(pts.map(function (p) { return {time: Math.round(p[0] / 1000), value: p[1]}; }));
      label(null);
    }
    function setSum(p) {
      if (p.on && !sum) {
        sum = sumSeries(chart, p.limit, 1);
        sized(chart, el, sum, p);
        fill();
      } else if (!p.on && sum) { chart.removeSeries(sum); sum = null; }
      else if (sum) { sum.setLimit(p.limit); sized(chart, el, sum, p); }
    }
    function held(list, ms) {                        // the last value at or before
      var a = 0, b = list.length - 1;
      if (!list.length || ms < list[0][0]) return null;
      while (a < b) { var m = (a + b + 1) >> 1; if (list[m][0] <= ms) a = m; else b = m - 1; }
      return list[a][1];
    }
    function label(sec) {
      var ms = sec == null ? Infinity : sec * 1000 + 999, t = held(pts, ms);
      leg.innerHTML = (sec == null ? '' : date(sec) + ' ' + local(sec) + ' ') + raw.map(function (p, i) {
        var v = held(p, ms);
        return '<span style="color:' + C(o.colors[i]) + '">' + esc(o.names(i)) + (o.invert(i) ? ' (1 &minus; p)' : '') + ' <b>' +
          (v == null ? '&ndash;' : P(val(i, v))) + '</b></span>'; }).join(' &middot; ') + (t == null || !sum ? '' : ' &middot; sum <b>' + t.toFixed(3) + '</b>');
    }
    chart.subscribeCrosshairMove(function (p) { label(p && p.point && p.time != null ? p.time : null); });
    clicks(chart, function () { return !!sum; });
    fill();
    setSum(o.sum);
    chart.timeScale().fitContent();
    return {series: true, draw: function () {}, redraw: fill, setSum: setSum, theme: function () { chart.applyOptions(look()); },
            destroy: function () { chart.remove(); if (leg.parentNode) leg.parentNode.removeChild(leg); }};
  }

  window.PMTV = {live: live, one: one, lines: lines, INDICATORS: IND, _: {ema: ema, boll: boll, vwap: vwap, rsi: rsi}};
})();
