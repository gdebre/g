/* Search page + remote control.
 *  - Spectator (default): looks like a search home page, listens on the relay, and on a "go"
 *    command addressed to it (or to everyone) redirects to the image results for the query.
 *  - Admin (long-press the logo or the bottom-right corner for 1.5 s): lists the connected
 *    spectator phones in order of arrival and sends each one its own query (or one query to all).
 * Relay: ntfy.sh (SSE subscribe + HTTP publish), no account. Freshness rules make sure a page
 * never acts on a command sent before it opened, nor on a command older than 10 minutes.
 */
(function () {
  'use strict';

  var C = window.CFG;
  var LOAD_MS = Date.now();
  var GO_MAX_AGE = 600;      // s: a "go" is honoured up to 10 min after it was sent (phone asleep, then woken)
  var PING_MAX_AGE = 60;     // s
  var MAX_TS_SKEW = 60;      // s: command timestamp vs relay receive time (blocks re-sent old commands)
  var LONG_PRESS_MS = 1500;
  var PING_EVERY_MS = 90000; // admin presence ping (ntfy.sh anonymous quota: 250 msgs/day per IP)
  var ONLINE_WINDOW = 200;   // s: phone listed as connected if heard from within this window
  var KEEP_DONE = 900;       // s: a redirected phone stays in the list (greyed) this long
  var ACK_WAIT_MS = 4000;
  var IMG_URL = 'https://www.google.com/search?tbm=isch&q=';

  /* ------------------------------------------------------------------ utils */
  var $ = function (id) { return document.getElementById(id); };
  function store(k, v) { try { if (v === null) localStorage.removeItem(k); else localStorage.setItem(k, v); } catch (e) {} }
  function load(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }
  function sget(k) { try { return sessionStorage.getItem(k); } catch (e) { return null; } }
  function sset(k, v) { try { sessionStorage.setItem(k, v); } catch (e) {} }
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
  function publish(topic, obj, opts) {
    opts = opts || {};
    var url = C.server + '/' + topic + (opts.cache === false ? '?cache=no' : '');
    // Plain text body, no custom headers => CORS "simple request" (no preflight), works with keepalive.
    return fetch(url, { method: 'POST', body: JSON.stringify(obj), keepalive: !!opts.keepalive, credentials: 'omit', cache: 'no-store' })
      .then(function (r) {
        if (r.status === 429) throw new Error('quota');
        if (!r.ok) throw new Error('HTTP ' + r.status);
        return r.json();
      });
  }

  /** Resilient subscription: SSE with manual reconnect + catch-up polling, deduplicated. */
  function Sub(topic, onMsg, onState) {
    this.topic = topic; this.onMsg = onMsg; this.onState = onState || function () {};
    this.es = null; this.on = false; this.seen = {}; this.base = null; this.last = null;
    this.skew = 0; this.lastEvt = 0; this.fails = 0; this.connected = false; this.onOpen = null;
  }
  Sub.prototype.start = function () {
    var self = this;
    this.on = true;
    this.connect();
    this.wd = setInterval(function () { self.watch(); }, 10000);
  };
  Sub.prototype.stop = function () {
    this.on = false; clearInterval(this.wd); clearTimeout(this.rt); clearInterval(this.pt); this.pt = null;
    if (this.es) { this.es.close(); this.es = null; }
    this.connected = false;
  };
  Sub.prototype.serverNow = function () { return now() + this.skew; };
  Sub.prototype.since = function () {
    var t = this.last || this.base;
    return t ? Math.floor(t) : null;
  };
  Sub.prototype.setConnected = function (v) {
    if (this.connected !== v) { this.connected = v; this.onState(v); }
  };
  Sub.prototype.connect = function () {
    if (!this.on) return;
    var self = this;
    clearTimeout(this.rt);
    if (this.es) { this.es.close(); this.es = null; }
    var s = this.since();
    var es;
    try { es = new EventSource(C.server + '/' + this.topic + '/sse' + (s ? '?since=' + s : '')); }
    catch (e) { this.fails++; this.reconnectLater(); return; }
    this.es = es; this.lastEvt = Date.now();
    var onData = function (e) {
      if (es !== self.es || !e.data) return;
      var d; try { d = JSON.parse(e.data); } catch (x) { return; }
      self.handle(d);
    };
    es.addEventListener('message', onData);
    es.addEventListener('open', onData);       // ntfy sends a named "open" event with server time
    es.addEventListener('keepalive', onData);
    es.onerror = function () {
      if (es !== self.es) return;
      es.close(); self.es = null; self.fails++;
      self.setConnected(false);
      self.reconnectLater();
    };
  };
  Sub.prototype.reconnectLater = function () {
    var self = this;
    if (!this.on) return;
    var delay = Math.min(1000 * Math.pow(2, Math.max(0, this.fails - 1)), 15000) * (0.75 + Math.random() * 0.5);
    clearTimeout(this.rt);
    this.rt = setTimeout(function () { self.connect(); }, delay);
    if (this.fails >= 2 && !this.pt) {   // SSE struggling: poll as a fallback until it recovers
      this.pt = setInterval(function () { self.poll(); }, 5000);
      this.poll();
    }
  };
  Sub.prototype.handle = function (d) {
    this.lastEvt = Date.now();
    if (d.event === 'open' || d.event === 'keepalive') {
      if (d.time) this.skew = d.time - now();
      if (d.event === 'open') {
        if (this.base === null) this.base = d.time;
        this.fails = 0;
        if (this.pt) { clearInterval(this.pt); this.pt = null; }
        this.setConnected(true);
        if (this.onOpen) this.onOpen();
      }
      return;
    }
    if (d.event !== 'message' || !d.id) return;
    if (this.seen[d.id]) return;
    this.seen[d.id] = 1;
    if (!this.last || d.time > this.last) this.last = d.time;
    this.onMsg(d, this);
  };
  Sub.prototype.poll = function () {
    var self = this;
    if (!this.on) return Promise.resolve();
    var s = this.since() || Math.floor(LOAD_MS / 1000);
    return fetch(C.server + '/' + this.topic + '/json?poll=1&since=' + s, { cache: 'no-store', credentials: 'omit' })
      .then(function (r) { return r.ok ? r.text() : ''; })
      .then(function (txt) {
        txt.split('\n').forEach(function (line) {
          if (!line.trim()) return;
          try { self.handle(JSON.parse(line)); } catch (e) {}
        });
      }).catch(function () {});
  };
  Sub.prototype.watch = function () {
    if (!this.on) return;
    var dead = !this.es || this.es.readyState === 2 || Date.now() - this.lastEvt > 75000;
    if (dead && visible()) { this.setConnected(false); this.connect(); }
  };
  /** Called when the page comes back (unlock, tab switch, network back): catch up, then fresh SSE. */
  Sub.prototype.resume = function () {
    if (!this.on) return;
    this.poll();
    if (!this.es || Date.now() - this.lastEvt > 5000) this.connect();
  };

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
  var spectatorSub = null;
  var sid = sget('sid') || (function () { var v = rnd(6); sset('sid', v); return v; })();
  var lastHello = 0, redirecting = false;

  function connectedAt() { return spectatorSub && spectatorSub.base !== null ? spectatorSub.base : Math.floor(LOAD_MS / 1000); }
  function report(t, extra, keepalive) {
    var m = { t: t, id: sid, p: platform(), c: connectedAt(), wl: Awake.active() ? 1 : 0, v: visible() ? 1 : 0 };
    if (extra) for (var k in extra) m[k] = extra[k];
    return publish(C.reply, m, { cache: false, keepalive: !!keepalive }).catch(function () {});
  }
  function hello() {
    if (Date.now() - lastHello < 20000) return;
    lastHello = Date.now();
    report('hello');
  }

  // nonce -> relay message id of its first appearance: a command re-published later gets a new
  // relay id with the same nonce, so it is recognised as a copy and ignored.
  var goNonces = {}, noncesReady = Promise.resolve();
  function noteNonce(d, m) {
    if (!m || m.t !== 'go' || typeof m.n !== 'string') return true;
    if (goNonces[m.n] && goNonces[m.n] !== d.id) return false;
    goNonces[m.n] = d.id;
    return true;
  }
  function loadRecentNonces() {
    noncesReady = fetch(C.server + '/' + C.topic + '/json?poll=1&since=3m', { cache: 'no-store', credentials: 'omit' })
      .then(function (r) { return r.ok ? r.text() : ''; })
      .then(function (txt) {
        txt.split('\n').forEach(function (line) {
          try { var d = JSON.parse(line); if (d.event === 'message') noteNonce(d, JSON.parse(d.message)); } catch (e) {}
        });
      }).catch(function () {});
    return noncesReady;
  }

  function onSpectatorMsg(d, sub) {
    var m; try { m = JSON.parse(d.message); } catch (e) { return; }
    if (!m || (m.t !== 'go' && m.t !== 'ping') || typeof m.ts !== 'number' || typeof m.n !== 'string') return;
    noncesReady.then(function () {
      if (redirecting) return;
      if (!noteNonce(d, m)) return;                                     // copy of an earlier command
      var srvNow = sub.serverNow();
      if (Math.abs(m.ts - d.time) > MAX_TS_SKEW) return;               // old command re-sent
      if (m.t === 'ping') {
        if (srvNow - d.time > PING_MAX_AGE) return;
        report('pong', { n: m.n });
        return;
      }
      if (m.to && m.to !== sid) return;                                 // addressed to another phone
      // Only commands sent after this page started listening, and not too old.
      var start = sub.base !== null ? sub.base : LOAD_MS / 1000;
      if (d.time < start - 1) return;
      if (srvNow - d.time > GO_MAX_AGE) return;
      var used = sget('used') || '';
      if (used.indexOf('|' + m.n + '|') >= 0) return;
      sset('used', (used.length > 2000 ? '' : used || '|') + m.n + '|');
      var q = String(m.q || '').trim().slice(0, 200);
      if (!q) return;
      redirecting = true;
      report('ack', { n: m.n, q: q }, true);                            // keepalive: survives the navigation
      location.replace(IMG_URL + encodeURIComponent(q));
    });
  }

  function startSpectator() {
    document.documentElement.className = '';
    document.title = 'Google';
    localize();
    if (spectatorSub) return;
    loadRecentNonces();
    spectatorSub = new Sub(C.topic, onSpectatorMsg);
    spectatorSub.onOpen = hello;
    spectatorSub.start();
    Awake.request();
  }
  function stopSpectator() {
    if (!spectatorSub) return;
    report('bye', null, true);
    spectatorSub.stop(); spectatorSub = null;
  }

  /* ================================================================== ADMIN */
  var adm = null;   // { sub, devices: {id: dev}, rows: {id: li}, sends: {nonce: send} }

  function onLongPress() { if (document.documentElement.className !== 'is-admin') enterAdmin(); }

  function enterAdmin() {
    stopSpectator();
    store('gm', 'a');
    document.documentElement.className = 'is-admin';
    document.title = 'Régie';
    if (adm) return;
    adm = { devices: {}, rows: {}, sends: {} };
    adm.sub = new Sub(C.reply, onReply, relayState);
    adm.sub.onOpen = function () { relayState(true); if (!adm.pinged) { adm.pinged = true; ping(); } };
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
  function srvNow() { return adm && adm.sub ? adm.sub.serverNow() : now(); }
  function command(t, q, to) { return { t: t, q: q || '', to: to || '', ts: Math.round(srvNow()), n: rnd(12) }; }
  function quotaMsg(e) { return e && e.message === 'quota' ? 'Quota du relais atteint pour ce réseau (250 messages/jour). Passez en 4G ↔ Wi-Fi.' : 'Échec de l’envoi (réseau ?). Réessayez.'; }

  function ping() {
    if (!adm) return;
    publish(C.topic, command('ping'), { cache: false })
      .catch(function (e) { if (e.message === 'quota') $('a-result').innerHTML = '<span class="bad">' + quotaMsg(e) + '</span>'; });
  }

  function onReply(d) {
    if (!adm) return;
    var m; try { m = JSON.parse(d.message); } catch (e) { return; }
    if (!m || typeof m.id !== 'string') return;
    var id = m.id.slice(0, 16), dev = adm.devices[id];
    var c = typeof m.c === 'number' ? m.c : d.time;
    if (m.t === 'bye') {
      if (dev && !dev.done) { delete adm.devices[id]; dropRow(id); }
      renderDevices(); return;
    }
    if (!dev || (dev.done && m.t !== 'ack' && c > dev.c)) {   // new phone, or same tab reopened after a reveal
      dev = adm.devices[id] = { c: c, first: Date.now(), done: null, pending: null };
    }
    dev.p = String(m.p || '').slice(0, 30);
    dev.last = d.time; dev.wl = !!m.wl; dev.v = m.v !== 0;
    if (c < dev.c || !dev.c) dev.c = c;
    if (m.t === 'ack' && typeof m.n === 'string') {
      var s = adm.sends[m.n];
      dev.done = { q: s ? s.q : String(m.q || ''), at: d.time };
      dev.pending = null;
      if (s) { s.acks[id] = 1; if (s === adm.lastAll) renderAllStatus(); }
    }
    renderDevices();
  }

  function shownDevices() {
    var out = [], t = srvNow();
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
    var list = shownDevices(), t = srvNow(), ol = $('a-list'), live = 0;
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
    publish(C.topic, m).then(function (res) {
      adm.sends[m.n] = { q: q, to: id, time: res.time || now(), acks: {} };
      addHistory(res.time || now(), q + ' → ' + ($('a-list').contains(adm.rows[id]) ? adm.rows[id].querySelector('.d-n').textContent : 'téléphone'));
      setTimeout(renderDevices, ACK_WAIT_MS + 100);
    }).catch(function (e) {
      if (dev.pending && dev.pending.n === m.n) { dev.pending.err = quotaMsg(e); dev.pending.sentAt = 0; }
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
    publish(C.topic, m).then(function (res) {
      var s = adm.sends[m.n] = { q: q, to: '', time: res.time || now(), sentAt: Date.now(), acks: {} };
      adm.lastAll = s;
      for (var id in adm.devices) if (!adm.devices[id].done) adm.devices[id].pending = { q: q, n: m.n, sentAt: Date.now() };
      addHistory(s.time, q + ' → tous');
      renderAllStatus(); renderDevices();
      setTimeout(function () { renderAllStatus(); renderDevices(); }, ACK_WAIT_MS + 100);
    }).catch(function (err) {
      $('a-result').innerHTML = '<span class="bad">✗ ' + quotaMsg(err) + '</span>';
    }).then(function () { setTimeout(function () { btn.disabled = false; }, 800); });
  });
  $('a-refresh').addEventListener('click', function () { if (adm) { adm.sub.resume(); ping(); } });
  $('a-spect').addEventListener('click', leaveAdmin);

  /* ================================================================== lifecycle */
  function resumeAll() {
    if (spectatorSub) { spectatorSub.resume(); if (spectatorSub.connected) hello(); }
    if (adm) { adm.sub.resume(); renderDevices(); }
  }
  document.addEventListener('visibilitychange', function () {
    if (visible()) { resumeAll(); }
    else if (spectatorSub && !redirecting) { report('st', null, true); }
  });
  window.addEventListener('pageshow', function (e) { if (e.persisted) resumeAll(); });
  window.addEventListener('online', resumeAll);
  window.addEventListener('focus', resumeAll);
  window.addEventListener('pagehide', function (e) { if (spectatorSub && !redirecting && !e.persisted) report('bye', null, true); });
  ['pointerdown', 'touchend', 'click', 'keydown'].forEach(function (ev) {
    document.addEventListener(ev, function () { if (Awake.wanted) Awake.gesture(); }, { capture: true, passive: true });
  });

  longPress($('logo'), onLongPress);
  longPress($('corner'), onLongPress);

  if (!C || !C.topic) return;
  if (document.documentElement.className === 'is-admin') enterAdmin(); else startSpectator();
})();
