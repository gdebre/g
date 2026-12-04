/* Search page + remote control.
 *  - Spectator (default): looks like a search home page, listens on the relay, and on a valid
 *    signed "go" command redirects to the image results for the query.
 *  - Admin (long-press the logo or the bottom-right corner for 1.5 s, then PIN once):
 *    sends signed commands and shows which spectator pages are connected / acknowledged.
 * Relay: ntfy.sh (SSE subscribe + HTTP publish). Commands are ECDSA P-256 signed; the private
 * key is stored encrypted with the PIN in config.js and decrypted on the admin phone only.
 */
(function () {
  'use strict';

  var C = window.CFG;
  var LOAD_MS = Date.now();
  var GO_MAX_AGE = 600;      // s: a "go" is honoured up to 10 min after it was sent (phone asleep, then woken)
  var PING_MAX_AGE = 60;     // s
  var MAX_SIGN_SKEW = 60;    // s: signed timestamp vs relay receive time (blocks replay of captured commands)
  var LONG_PRESS_MS = 1500;
  var PING_EVERY_MS = 90000; // admin presence ping (ntfy.sh anonymous quota: 250 msgs/day per IP)
  var ONLINE_WINDOW = 200;   // s: device shown as connected if heard from within this window
  var IMG_URL = 'https://www.google.com/search?tbm=isch&q=';

  /* ------------------------------------------------------------------ utils */
  var $ = function (id) { return document.getElementById(id); };
  var enc = new TextEncoder();
  function store(k, v) { try { if (v === null) localStorage.removeItem(k); else localStorage.setItem(k, v); } catch (e) {} }
  function load(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }
  function sget(k) { try { return sessionStorage.getItem(k); } catch (e) { return null; } }
  function sset(k, v) { try { sessionStorage.setItem(k, v); } catch (e) {} }
  function b64u(buf) {
    var s = '', b = new Uint8Array(buf);
    for (var i = 0; i < b.length; i++) s += String.fromCharCode(b[i]);
    return btoa(s).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  }
  function unb64u(str) {
    str = str.replace(/-/g, '+').replace(/_/g, '/');
    while (str.length % 4) str += '=';
    var s = atob(str), b = new Uint8Array(s.length);
    for (var i = 0; i < s.length; i++) b[i] = s.charCodeAt(i);
    return b;
  }
  function rnd(n) { var a = new Uint8Array(n); crypto.getRandomValues(a); return b64u(a); }
  function now() { return Date.now() / 1000; }
  function hhmmss(t) { var d = new Date(t * 1000); return d.toLocaleTimeString('fr-FR', { hour: '2-digit', minute: '2-digit', second: '2-digit' }); }
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function visible() { return document.visibilityState !== 'hidden'; }
  function platform() {
    var u = navigator.userAgent, os = /iPhone/.test(u) ? 'iPhone' : /iPad|Macintosh/.test(u) && 'ontouchend' in document ? 'iPad' : /Android/.test(u) ? 'Android' : /Windows/.test(u) ? 'PC' : /Mac/.test(u) ? 'Mac' : 'Appareil';
    var br = /CriOS|Chrome/.test(u) && !/Edg|SamsungBrowser|OPR/.test(u) ? 'Chrome' : /FxiOS|Firefox/.test(u) ? 'Firefox' : /SamsungBrowser/.test(u) ? 'Samsung' : /Edg/.test(u) ? 'Edge' : /Safari/.test(u) ? 'Safari' : '';
    return br ? os + ' · ' + br : os;
  }
  function signedText(m) { return ['v1', m.t, m.q || '', m.ts, m.n].join('|'); }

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

  /* ------------------------------------------------------------------ crypto */
  var pubKeyP = null;
  function pubKey() {
    if (!pubKeyP) pubKeyP = crypto.subtle.importKey('jwk', { kty: 'EC', crv: 'P-256', x: C.pub.x, y: C.pub.y, ext: true },
      { name: 'ECDSA', namedCurve: 'P-256' }, false, ['verify']);
    return pubKeyP;
  }
  function verify(m) {
    if (!m || typeof m.s !== 'string' || typeof m.n !== 'string' || typeof m.ts !== 'number') return Promise.resolve(false);
    return pubKey().then(function (k) {
      return crypto.subtle.verify({ name: 'ECDSA', hash: 'SHA-256' }, k, unb64u(m.s), enc.encode(signedText(m)));
    }).catch(function () { return false; });
  }
  function privKey(jwk) {
    return crypto.subtle.importKey('jwk', { kty: 'EC', crv: 'P-256', x: jwk.x, y: jwk.y, d: jwk.d, ext: true },
      { name: 'ECDSA', namedCurve: 'P-256' }, false, ['sign']);
  }
  function sign(key, m) {
    return crypto.subtle.sign({ name: 'ECDSA', hash: 'SHA-256' }, key, enc.encode(signedText(m)))
      .then(function (sig) { m.s = b64u(sig); return m; });
  }
  /** PIN -> PBKDF2 -> AES-GCM key -> decrypt the private scalar shipped in config.js. */
  function unlock(pin) {
    var E = C.enc;
    return crypto.subtle.importKey('raw', enc.encode(pin), 'PBKDF2', false, ['deriveKey'])
      .then(function (base) {
        return crypto.subtle.deriveKey({ name: 'PBKDF2', hash: 'SHA-256', salt: unb64u(E.salt), iterations: E.iter },
          base, { name: 'AES-GCM', length: 256 }, false, ['decrypt']);
      })
      .then(function (k) { return crypto.subtle.decrypt({ name: 'AES-GCM', iv: unb64u(E.iv) }, k, unb64u(E.ct)); })
      .then(function (plain) {
        var jwk = { x: C.pub.x, y: C.pub.y, d: new TextDecoder().decode(plain) };
        return privKey(jwk).then(function () { return jwk; });
      });
  }

  /* ------------------------------------------------------------------ keep screen awake */
  var Awake = {
    lock: null, wanted: false, video: null,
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
    active: function () { var v = $('ns'); return !!this.lock || (v && !v.paused); },
    release: function () {
      this.wanted = false;
      if (this.lock) { try { this.lock.release(); } catch (e) {} this.lock = null; }
      var v = $('ns'); if (v) v.pause();
    }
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
  var sid = sget('sid') || (function () { var v = rnd(4); sset('sid', v); return v; })();
  var lastHello = 0, redirecting = false;

  function report(t, extra, keepalive) {
    var m = { t: t, id: sid, p: platform(), wl: Awake.active() ? 1 : 0, v: visible() ? 1 : 0 };
    if (extra) for (var k in extra) m[k] = extra[k];
    return publish(C.reply, m, { cache: false, keepalive: !!keepalive }).catch(function () {});
  }
  function hello() {
    if (Date.now() - lastHello < 20000) return;
    lastHello = Date.now();
    report('hello');
  }

  // nonce -> relay message id of its first appearance. A signed "go" re-published by someone else gets a
  // new relay id with the same nonce: that is a replay, even inside the 60 s signing window.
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
    if (!m || (m.t !== 'go' && m.t !== 'ping')) return;
    Promise.all([verify(m), noncesReady]).then(function (r) {
      var ok = r[0];
      if (!ok || redirecting) return;
      if (!noteNonce(d, m)) return;                                     // replay of an earlier command
      var srvNow = sub.serverNow();
      if (Math.abs(m.ts - d.time) > MAX_SIGN_SKEW) return;            // replayed old signed message
      if (m.t === 'ping') {
        if (srvNow - d.time > PING_MAX_AGE) return;
        report('pong', { n: m.n });
        return;
      }
      // "go": only commands sent after this page started listening, and not too old.
      var start = sub.base !== null ? sub.base : LOAD_MS / 1000;
      if (d.time < start - 1) return;
      if (srvNow - d.time > GO_MAX_AGE) return;
      var used = sget('used') || '';
      if (used.indexOf('|' + m.n + '|') >= 0) return;
      sset('used', (used || '|') + m.n + '|');
      var q = String(m.q || '').trim().slice(0, 200);
      if (!q) return;
      redirecting = true;
      report('ack', { n: m.n }, true);                                  // keepalive: survives the navigation
      location.replace(IMG_URL + encodeURIComponent(q));
    });
  }

  function startSpectator() {
    document.documentElement.className = '';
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
    spectatorSub.stop(); spectatorSub = null;
    report('bye', null, true);
  }

  /* ================================================================== PIN */
  var pinFails = 0, pinLockedUntil = 0;
  function askPin() {
    $('pin').hidden = false; $('pin-msg').textContent = ''; $('pin-in').value = '';
    setTimeout(function () { $('pin-in').focus(); }, 50);
  }
  function closePin() { $('pin').hidden = true; $('pin-in').blur(); }
  $('pin-cancel').addEventListener('click', closePin);
  $('pin-form').addEventListener('submit', function (e) {
    e.preventDefault();
    var pin = $('pin-in').value.trim();
    if (!pin) return;
    if (Date.now() < pinLockedUntil) { $('pin-msg').textContent = 'Réessayez dans quelques secondes'; return; }
    $('pin-ok').disabled = true; $('pin-msg').textContent = '…';
    unlock(pin).then(function (jwk) {
      store('gk', JSON.stringify(jwk));
      closePin(); enterAdmin();
    }).catch(function () {
      pinFails++;
      if (pinFails >= 5) { pinLockedUntil = Date.now() + 30000; pinFails = 0; }
      $('pin-msg').textContent = 'Code incorrect';
      var box = document.querySelector('.pin-box'); box.classList.remove('shake'); void box.offsetWidth; box.classList.add('shake');
      $('pin-in').value = '';
    }).then(function () { $('pin-ok').disabled = false; });
  });

  function onLongPress() {
    if (document.documentElement.className === 'is-admin') return;
    if (load('gk')) enterAdmin(); else askPin();
  }

  /* ================================================================== ADMIN */
  var adm = null;   // { key, sub, devices, acks, pingTimer }

  function enterAdmin() {
    var jwk; try { jwk = JSON.parse(load('gk')); } catch (e) { jwk = null; }
    if (!jwk || !jwk.d) { store('gk', null); store('gm', null); askPin(); return; }
    stopSpectator();
    store('gm', 'a');
    document.documentElement.className = 'is-admin';
    document.title = 'Régie';
    if (adm) return;
    privKey(jwk).then(function (key) {
      adm = { key: key, devices: {}, acks: {}, last: null };
      adm.sub = new Sub(C.reply, onReply, function (up) { relayState(up); });
      adm.sub.onOpen = function () { relayState(true); if (!adm.pinged) { adm.pinged = true; ping(); } };
      adm.sub.start();
      adm.pingTimer = setInterval(function () { if (visible()) ping(); }, PING_EVERY_MS);
      adm.renderTimer = setInterval(renderDevices, 5000);
      Awake.request();
      renderDevices();
    }).catch(function () { store('gk', null); askPin(); });
  }
  function leaveAdmin(forget) {
    if (adm) { adm.sub.stop(); clearInterval(adm.pingTimer); clearInterval(adm.renderTimer); adm = null; }
    store('gm', null);
    if (forget) store('gk', null);
    document.title = 'Google';
    startSpectator();
  }

  function relayState(up) {
    var el = $('a-relay');
    el.className = 'pill ' + (up ? 'ok' : 'warn');
    el.textContent = up ? 'relais connecté' : 'reconnexion…';
  }
  function srvNow() { return adm && adm.sub ? adm.sub.serverNow() : now(); }

  function signed(t, q) {
    var m = { t: t, q: q || '', ts: Math.round(srvNow()), n: rnd(9) };
    return sign(adm.key, m);
  }
  function ping() {
    if (!adm) return;
    signed('ping').then(function (m) { return publish(C.topic, m, { cache: false }); })
      .catch(function (e) { if (e.message === 'quota') showResult('bad', 'Quota du relais atteint pour ce réseau (250 messages/jour). Changez de réseau (4G ↔ Wi-Fi).'); });
  }

  function onReply(d) {
    if (!adm) return;
    var m; try { m = JSON.parse(d.message); } catch (e) { return; }
    if (!m || typeof m.id !== 'string') return;
    var id = m.id.slice(0, 12);
    if (m.t === 'bye') { delete adm.devices[id]; renderDevices(); return; }
    adm.devices[id] = { p: String(m.p || '').slice(0, 30), last: d.time, wl: !!m.wl, v: m.v !== 0 };
    if (m.t === 'ack' && typeof m.n === 'string') {
      adm.devices[id].gone = true;     // page has redirected
      (adm.acks[m.n] = adm.acks[m.n] || {})[id] = d.time;
      if (adm.last && adm.last.n === m.n) renderSendStatus();
    }
    renderDevices();
  }

  function liveDevices() {
    var out = [], t = srvNow();
    for (var id in adm.devices) {
      var x = adm.devices[id];
      if (!x.gone && t - x.last <= ONLINE_WINDOW) out.push({ id: id, d: x });
    }
    return out.sort(function (a, b) { return b.d.last - a.d.last; });
  }
  function renderDevices() {
    if (!adm) return;
    var live = liveDevices(), t = srvNow();
    $('a-count').textContent = live.length;
    $('a-list').innerHTML = live.map(function (e) {
      var ago = Math.max(0, Math.round(t - e.d.last));
      var state = !e.d.v ? 'en veille' : e.d.wl ? 'écran maintenu allumé' : 'écran peut s’éteindre';
      return '<li><span><span class="dot' + (e.d.v ? '' : ' sleep') + '"></span>' + esc(e.d.p) + ' — ' + state + '</span><span>' + ago + ' s</span></li>';
    }).join('') || '<li><span>Aucun téléphone connecté pour l’instant</span></li>';
  }

  function showResult(cls, html) { $('a-result').innerHTML = '<span class="' + cls + '">' + html + '</span>'; }
  function renderSendStatus() {
    var L = adm.last; if (!L) return;
    var acks = Object.keys(adm.acks[L.n] || {}).length;
    var base = 'Envoyé « ' + esc(L.q) + ' » à ' + hhmmss(L.time) + '. ';
    if (acks > 0) showResult('ok', '✓ ' + base + 'Reçu par ' + acks + ' téléphone' + (acks > 1 ? 's' : '') + ' (redirigé' + (acks > 1 ? 's' : '') + ').');
    else if (Date.now() - L.sentAt < 4000) showResult('warn', '… ' + base + 'En attente de l’accusé de réception…');
    else showResult('warn', '⚠ ' + base + 'Aucun accusé de réception. Si le téléphone est verrouillé, la recherche s’ouvrira dès qu’il sera déverrouillé (valable 10 min).');
  }

  $('a-form').addEventListener('submit', function (e) {
    e.preventDefault();
    if (!adm) return;
    var q = $('a-q').value.replace(/\s+/g, ' ').trim();
    if (!q) { $('a-q').focus(); return; }
    var btn = $('a-go'); btn.disabled = true;
    showResult('warn', 'Envoi…');
    signed('go', q).then(function (m) {
      return publish(C.topic, m).then(function (res) {
        adm.last = { n: m.n, q: q, time: res.time || now(), sentAt: Date.now() };
        var li = document.createElement('li');
        li.textContent = hhmmss(adm.last.time) + ' — ' + q;
        $('a-hist').insertBefore(li, $('a-hist').firstChild);
        renderSendStatus();
        setTimeout(renderSendStatus, 4100);
        setTimeout(renderSendStatus, 15000);
      });
    }).catch(function (err) {
      showResult('bad', err.message === 'quota'
        ? '✗ Quota du relais atteint pour ce réseau. Passez en 4G (ou Wi-Fi) et renvoyez.'
        : '✗ Échec de l’envoi (réseau ?). Réessayez.');
    }).then(function () { setTimeout(function () { btn.disabled = false; }, 800); });
  });
  $('a-refresh').addEventListener('click', function () { if (adm) { adm.sub.resume(); ping(); } });
  $('a-spect').addEventListener('click', function () { leaveAdmin(false); });
  $('a-forget').addEventListener('click', function () { if (confirm('Effacer la clé de ce téléphone ? Le code sera redemandé.')) leaveAdmin(true); });

  /* ================================================================== lifecycle */
  function resumeAll() {
    if (spectatorSub) { spectatorSub.resume(); if (spectatorSub.connected) hello(); else spectatorSub.onOpen = function () { hello(); }; }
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

  if (!C || !C.topic || !window.crypto || !crypto.subtle) return;  // misconfigured/insecure context: stay a plain page
  if (document.documentElement.className === 'is-admin') enterAdmin(); else startSpectator();
})();
