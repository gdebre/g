/* Search page + remote control.
 *  - Spectator (default): looks like a search home page, listens on the relay, and on a "go"
 *    command addressed to it (or to everyone) redirects to the image results for the query.
 *  - Admin (long-press the logo or the bottom-right corner for 1.5 s): lists the connected
 *    spectator phones in order of arrival and sends each one its own query (or one query to all).
 * Relay (mqtt5.js): two free public MQTT brokers used in parallel, no account. Each page load has its
 * own broker session, so a page never sees a command sent before it opened; brokers drop a command
 * after 10 minutes.
 */
(function () {
  'use strict';

  var C = window.CFG;
  var LOAD_MS = Date.now();
  var GO_MAX_AGE = 600;      // s: a sleeping phone still gets its "go" up to 10 min after it was sent
  var LONG_PRESS_MS = 1500;
  var PING_EVERY_MS = 30000; // admin presence ping
  var ONLINE_WINDOW = 200;   // s: phone listed as connected if heard from within this window
  var KEEP_DONE = 900;       // s: a redirected phone stays in the list (greyed) this long
  var ACK_WAIT_MS = 4000;
  var IMG_URL = 'https://www.google.com/search?tbm=isch&q=';

  /* ------------------------------------------------------------------ utils */
  var $ = function (id) { return document.getElementById(id); };
  function store(k, v) { try { if (v === null) localStorage.removeItem(k); else localStorage.setItem(k, v); } catch (e) {} }
  function load(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }
  function rnd(n) {
    var a = new Uint8Array(n), s = '', abc = 'abcdefghijkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    crypto.getRandomValues(a);
    for (var i = 0; i < n; i++) s += abc[a[i] % abc.length];
    return s;
  }
  function now() { return Date.now() / 1000; }
  function hhmmss(t) { return new Date(t * 1000).toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit', second: '2-digit' }); }
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function visible() { return document.visibilityState !== 'hidden'; }
  function platform() {
    var u = navigator.userAgent, os = /iPhone/.test(u) ? 'iPhone' : /iPad|Macintosh/.test(u) && 'ontouchend' in document ? 'iPad' : /Android/.test(u) ? 'Android' : /Windows/.test(u) ? 'PC' : /Mac/.test(u) ? 'Mac' : 'Appareil';
    var br = /CriOS|Chrome/.test(u) && !/Edg|SamsungBrowser|OPR/.test(u) ? 'Chrome' : /FxiOS|Firefox/.test(u) ? 'Firefox' : /SamsungBrowser/.test(u) ? 'Samsung' : /Edg/.test(u) ? 'Edge' : /Safari/.test(u) ? 'Safari' : '';
    return br ? os + ' · ' + br : os;
  }

  /* ------------------------------------------------------------------ relay */
  function relay(topic, onMsg, onState) {
    return new Relay({ brokers: C.brokers, clientId: 'g' + rnd(20), topic: topic, onMessage: onMsg, onState: onState });
  }

  /* ------------------------------------------------------------------ keep screen awake */
  var Awake = {
    lock: null, wanted: false,
    request: function () {
      var self = this;
      this.wanted = true;
      if (!visible()) return;
      if ('wakeLock' in navigator && !this.lock) {
        navigator.wakeLock.request('screen').then(function (l) {
          self.lock = l;
          l.addEventListener('release', function () { self.lock = null; });
        }).catch(function () {});
      }
    },
    gesture: function () {   // inside a user gesture: retry wake lock, and start the silent video fallback
      this.request();
      var v = $('ns');
      if (v && v.paused && (!('wakeLock' in navigator) || !this.lock)) {
        try { var p = v.play(); if (p && p.catch) p.catch(function () {}); } catch (e) {}
      }
    },
    active: function () { var v = $('ns'); return !!this.lock || (v && !v.paused); }
  };
  document.addEventListener('visibilitychange', function () { if (visible() && Awake.wanted) Awake.request(); });

  /* ------------------------------------------------------------------ long press */
  function longPress(el, cb) {
    var t = null, x = 0, y = 0;
    function clear() { if (t) { clearTimeout(t); t = null; } }
    el.addEventListener('pointerdown', function (e) {
      x = e.clientX; y = e.clientY; clear();
      t = setTimeout(function () { t = null; if (navigator.vibrate) navigator.vibrate(40); cb(); }, LONG_PRESS_MS);
    });
    el.addEventListener('pointermove', function (e) { if (t && Math.abs(e.clientX - x) + Math.abs(e.clientY - y) > 14) clear(); });
    ['pointerup', 'pointercancel', 'pointerleave'].forEach(function (ev) { el.addEventListener(ev, clear); });
    el.addEventListener('contextmenu', function (e) { e.preventDefault(); });
    el.addEventListener('touchstart', function (e) { if (e.cancelable) e.preventDefault(); }, { passive: false });
  }

  /* ------------------------------------------------------------------ i18n (spectator) */
  function localize() {
    var lang = (navigator.language || 'fr').toLowerCase();
    var fr = lang.indexOf('fr') === 0;
    var T = fr ? { all: 'Tous', images: 'Images', signin: 'Connexion', settings: 'Paramètres', privacy: 'Confidentialité', terms: 'Conditions' }
      : { all: 'All', images: 'Images', signin: 'Sign in', settings: 'Settings', privacy: 'Privacy', terms: 'Terms' };
    document.documentElement.lang = fr ? 'fr' : 'en';
    Array.prototype.forEach.call(document.querySelectorAll('[data-i18n]'), function (el) { el.textContent = T[el.getAttribute('data-i18n')]; });
    var countries = { 'fr-fr': 'France', 'fr-be': 'Belgique', 'fr-ch': 'Suisse', 'fr-ca': 'Canada', 'fr-lu': 'Luxembourg', 'fr': 'France',
      'en-us': 'United States', 'en-gb': 'United Kingdom', 'en-ca': 'Canada', 'en-au': 'Australia', 'en-ie': 'Ireland' };
    $('country').textContent = countries[lang] || '';
  }

  /* ================================================================== SPECTATOR */
  var spec = null;
  var sid = rnd(8);          // one id per page load
  var seq = 0, lastHello = 0, redirecting = false;

  // Ages rather than times: phone clocks may be wrong, the admin converts with its own clock.
  function report(t, extra) {
    if (!spec) return Promise.resolve();
    var m = { t: t, id: sid, n: rnd(12), s: ++seq, p: platform(), age: Math.round((Date.now() - LOAD_MS) / 1000), wl: Awake.active() ? 1 : 0, v: visible() ? 1 : 0 };
    if (extra) for (var k in extra) m[k] = extra[k];
    return spec.send(C.reply, m, 60).catch(function () {});
  }
  function hello() {
    if (Date.now() - lastHello < 5000) return;
    lastHello = Date.now();
    report('hello');
  }

  function onCommand(m) {
    if (redirecting) return;
    if (m.t === 'ping') { report('pong'); return; }
    if (m.t !== 'go' || (m.to && m.to !== sid)) return;                 // not for this phone
    var q = String(m.q || '').trim().slice(0, 200);
    if (!q) return;
    redirecting = true;
    var gone = false;
    function go() { if (!gone) { gone = true; location.replace(IMG_URL + encodeURIComponent(q)); } }
    report('ack', { r: m.n, q: q }).then(go);                           // leave once the ack is out…
    setTimeout(go, 500);                                                // …but never wait for long
  }

  function startSpectator() {
    document.documentElement.className = '';
    document.title = 'Google';
    localize();
    if (spec) return;
    spec = relay(C.topic, onCommand, function (any, up) { if (up) hello(); });
    spec.start();
    Awake.request();
  }
  function stopSpectator() {
    if (!spec) return;
    var s = spec;
    report('bye'); spec = null;
    sid = rnd(8); seq = 0; lastHello = 0; LOAD_MS = Date.now();          // coming back = a new phone
    setTimeout(function () { s.stop(); }, 1000);
  }

  /* ================================================================== ADMIN */
  var adm = null;   // { sub, devices: {id: dev}, left: {id: 1}, rows: {id: li}, sends: {nonce: send} }

  function onLongPress() { if (document.documentElement.className !== 'is-admin') enterAdmin(); }

  function enterAdmin() {
    stopSpectator();
    store('gm', 'a');
    document.documentElement.className = 'is-admin';
    document.title = 'Régie';
    if (adm) return;
    adm = { devices: {}, left: {}, rows: {}, sends: {} };
    adm.sub = relay(C.reply, onReply, function (any, up) { relayState(any); if (up) ping(); });
    adm.sub.start();
    adm.pingTimer = setInterval(function () { if (visible()) ping(); }, PING_EVERY_MS);
    adm.renderTimer = setInterval(renderDevices, 2000);
    Awake.request();
    renderDevices();
  }
  function leaveAdmin() {
    if (adm) { adm.sub.stop(); clearInterval(adm.pingTimer); clearInterval(adm.renderTimer); $('a-list').innerHTML = ''; adm = null; }
    store('gm', null);
    startSpectator();
  }

  function relayState(up) {
    var el = $('a-relay');
    el.className = 'pill ' + (up ? 'ok' : 'warn');
    el.textContent = up ? 'relais connecté' : 'reconnexion…';
  }
  function command(t, q, to) { return { t: t, q: q || '', to: to || '', n: rnd(12) }; }
  var SEND_ERR = 'Échec de l’envoi (réseau ?). Réessayez.';

  function ping() { if (adm) adm.sub.send(C.topic, command('ping'), 30).catch(function () {}); }

  function onReply(m) {
    if (!adm || typeof m.id !== 'string') return;
    var id = m.id.slice(0, 16), dev = adm.devices[id], t = now(), sq = +m.s || 0;
    if (adm.left[id]) return;                                 // late copy from a closed page
    if (dev && sq < dev.s) return;                            // out of order
    if (m.t === 'bye') {
      adm.left[id] = 1;
      if (dev && !dev.done) { delete adm.devices[id]; dropRow(id); }
      renderDevices(); return;
    }
    if (dev && dev.done) return;
    var c = t - Math.max(0, +m.age || 0);
    if (!dev) dev = adm.devices[id] = { c: c, first: Date.now(), done: null, pending: null };
    dev.s = sq;
    dev.p = String(m.p || '').slice(0, 30);
    dev.last = t; dev.wl = !!m.wl; dev.v = m.v !== 0;
    if (m.t === 'ack' && typeof m.r === 'string') {
      var s = adm.sends[m.r];
      dev.done = { q: s ? s.q : String(m.q || ''), at: t };
      dev.pending = null;
      if (s) { s.acks[id] = 1; if (s === adm.lastAll) renderAllStatus(); }
    }
    renderDevices();
  }

  function shownDevices() {
    var out = [], t = now();
    for (var id in adm.devices) {
      var x = adm.devices[id];
      if (x.done ? t - x.done.at <= KEEP_DONE : t - x.last <= ONLINE_WINDOW) out.push({ id: id, d: x });
      else { delete adm.devices[id]; dropRow(id); }
    }
    return out.sort(function (a, b) { return a.d.c - b.d.c || a.d.first - b.d.first; });
  }

  function dropRow(id) {
    var li = adm.rows[id];
    if (li && li.contains(document.activeElement)) return;   // never yank a row while typing in it
    if (li && li.parentNode) li.parentNode.removeChild(li);
    delete adm.rows[id];
  }

  function rowFor(id) {
    var li = adm.rows[id];
    if (li) return li;
    li = document.createElement('li');
    li.className = 'dev';
    li.innerHTML = '<div class="d-top"><span class="d-n"></span><span class="d-info"></span><span class="d-ago"></span></div>' +
      '<form class="a-send" autocomplete="off"><input type="text" placeholder="Célébrité pour ce téléphone" autocomplete="off" autocorrect="off" autocapitalize="words" spellcheck="false" enterkeyhint="send" maxlength="120"><button type="submit">Envoyer</button></form>' +
      '<div class="d-st"></div>';
    li.querySelector('form').addEventListener('submit', function (e) {
      e.preventDefault();
      var input = li.querySelector('input');
      var q = input.value.replace(/\s+/g, ' ').trim();
      if (!q) { input.focus(); return; }
      sendTo(id, q, li.querySelector('button'));
    });
    adm.rows[id] = li;
    return li;
  }

  function renderDevices() {
    if (!adm) return;
    var list = shownDevices(), t = now(), ol = $('a-list'), live = 0;
    list.forEach(function (e, i) {
      var d = e.d, li = rowFor(e.id);
      if (ol.children[i] !== li) ol.insertBefore(li, ol.children[i] || null);
      if (!d.done) live++;
      li.querySelector('.d-n').textContent = 'Téléphone ' + (i + 1);
      var state = d.done ? 'redirigé' : !d.v ? 'en veille' : d.wl ? 'écran maintenu allumé' : 'écran peut s’éteindre';
      li.querySelector('.d-info').innerHTML = '<span class="dot' + (d.done ? ' off' : d.v ? '' : ' sleep') + '"></span>' +
        esc(d.p) + ' · arrivé à ' + hhmmss(d.c) + ' · ' + state;
      li.querySelector('.d-ago').textContent = d.done ? '' : Math.max(0, Math.round(t - d.last)) + ' s';
      li.className = 'dev' + (d.done ? ' gone' : '') + (!d.done && Date.now() - d.first < 10000 ? ' new' : '');
      var btn = li.querySelector('button'), input = li.querySelector('input');
      if (d.done) { btn.disabled = true; input.disabled = true; }
      else if (!d.pending || Date.now() - d.pending.sentAt > 1500) { btn.disabled = false; input.disabled = false; }
      var st = li.querySelector('.d-st');
      if (d.done) st.innerHTML = '<span class="ok">✓ Redirigé vers « ' + esc(d.done.q) + ' » à ' + hhmmss(d.done.at) + '</span>';
      else if (d.pending && d.pending.err) st.innerHTML = '<span class="bad">✗ ' + esc(d.pending.err) + '</span>';
      else if (d.pending && Date.now() - d.pending.sentAt < ACK_WAIT_MS) st.innerHTML = '<span class="warn">… « ' + esc(d.pending.q) + ' » envoyé, en attente de confirmation</span>';
      else if (d.pending) st.innerHTML = '<span class="warn">⚠ « ' + esc(d.pending.q) + ' » envoyé, pas de confirmation : téléphone en veille ? La recherche s’ouvrira à son réveil (10 min max).</span>';
      else st.innerHTML = '';
    });
    for (var id in adm.rows) if (!adm.devices[id]) dropRow(id);
    $('a-count').textContent = live;
    $('a-empty').style.display = list.length ? 'none' : '';
  }

  function addHistory(time, label) {
    var li = document.createElement('li');
    li.textContent = hhmmss(time) + ' — ' + label;
    $('a-hist').insertBefore(li, $('a-hist').firstChild);
  }

  function sendTo(id, q, btn) {
    var dev = adm.devices[id];
    if (!dev || dev.done) return;
    btn.disabled = true;
    var m = command('go', q, id);
    dev.pending = { q: q, n: m.n, sentAt: Date.now() };
    renderDevices();
    adm.sends[m.n] = { q: q, to: id, time: now(), acks: {} };
    adm.sub.send(C.topic, m, GO_MAX_AGE).then(function () {
      addHistory(now(), q + ' → ' + ($('a-list').contains(adm.rows[id]) ? adm.rows[id].querySelector('.d-n').textContent : 'téléphone'));
      setTimeout(renderDevices, ACK_WAIT_MS + 100);
    }).catch(function () {
      if (dev.pending && dev.pending.n === m.n) { dev.pending.err = SEND_ERR; dev.pending.sentAt = 0; }
      renderDevices();
    });
  }

  function renderAllStatus() {
    var s = adm.lastAll; if (!s) return;
    var acks = Object.keys(s.acks).length;
    var base = '« ' + esc(s.q) + ' » envoyé à tous à ' + hhmmss(s.time) + '. ';
    var cls = acks ? 'ok' : 'warn';
    var txt = acks ? '✓ ' + base + 'Reçu par ' + acks + ' téléphone' + (acks > 1 ? 's' : '') + '.'
      : Date.now() - s.sentAt < ACK_WAIT_MS ? '… ' + base + 'En attente de confirmation…'
      : '⚠ ' + base + 'Aucune confirmation (téléphones en veille ? Ils s’ouvriront à leur réveil, 10 min max).';
    $('a-result').innerHTML = '<span class="' + cls + '">' + txt + '</span>';
  }

  $('a-form').addEventListener('submit', function (e) {
    e.preventDefault();
    if (!adm) return;
    var q = $('a-q').value.replace(/\s+/g, ' ').trim();
    if (!q) { $('a-q').focus(); return; }
    var btn = $('a-go'); btn.disabled = true;
    $('a-result').innerHTML = '<span class="warn">Envoi…</span>';
    var m = command('go', q, '');
    var s = adm.sends[m.n] = { q: q, to: '', time: now(), sentAt: Date.now(), acks: {} };
    adm.sub.send(C.topic, m, GO_MAX_AGE).then(function () {
      adm.lastAll = s;
      for (var id in adm.devices) if (!adm.devices[id].done) adm.devices[id].pending = { q: q, n: m.n, sentAt: Date.now() };
      addHistory(s.time, q + ' → tous');
      renderAllStatus(); renderDevices();
      setTimeout(function () { renderAllStatus(); renderDevices(); }, ACK_WAIT_MS + 100);
    }).catch(function () {
      $('a-result').innerHTML = '<span class="bad">✗ ' + SEND_ERR + '</span>';
    }).then(function () { setTimeout(function () { btn.disabled = false; }, 800); });
  });
  $('a-refresh').addEventListener('click', function () { if (adm) { adm.sub.resume(); ping(); } });
  $('a-spect').addEventListener('click', leaveAdmin);

  /* ================================================================== lifecycle */
  function resumeAll() {
    if (spec) { spec.resume(); if (spec.count()) hello(); }
    if (adm) { adm.sub.resume(); if (adm.sub.count()) ping(); renderDevices(); }
  }
  document.addEventListener('visibilitychange', function () {
    if (visible()) { resumeAll(); }
    else if (spec && !redirecting) { report('st'); }
  });
  window.addEventListener('pageshow', function (e) { if (!e.persisted) return; if (redirecting) location.reload(); else resumeAll(); });
  window.addEventListener('online', resumeAll);
  window.addEventListener('focus', resumeAll);
  window.addEventListener('pagehide', function (e) { if (spec && !redirecting && !e.persisted) report('bye'); });
  ['pointerdown', 'touchend', 'click', 'keydown'].forEach(function (ev) {
    document.addEventListener(ev, function () { if (Awake.wanted) Awake.gesture(); }, { capture: true, passive: true });
  });

  longPress($('logo'), onLongPress);
  longPress($('corner'), onLongPress);

  if (!C || !C.topic) return;
  if (document.documentElement.className === 'is-admin') enterAdmin(); else startSpectator();
})();
