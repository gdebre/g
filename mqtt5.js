/* Minimal MQTT 5 client over WebSocket (browser + Node 22): QoS 0/1, persistent session, auto-reconnect.
 * A persistent session makes the broker queue commands while a phone sleeps; a new page uses a new
 * client id, so it can never receive a command sent before it opened. */
(function (root) {
  'use strict';
  var enc = new TextEncoder(), dec = new TextDecoder();
  function u16(n) { return [n >> 8 & 255, n & 255]; }
  function u32(n) { return [n >>> 24 & 255, n >>> 16 & 255, n >>> 8 & 255, n & 255]; }
  function str(s) { var b = Array.from(enc.encode(s)); return u16(b.length).concat(b); }
  function vint(n) { var o = []; do { var b = n % 128; n = Math.floor(n / 128); o.push(n ? b | 128 : b); } while (n); return o; }
  function packet(head, body) { return new Uint8Array([head].concat(vint(body.length), body)); }
  function readVint(b, i) {   // -> [value, next index] or null if incomplete
    var v = 0, m = 1, x;
    do { if (i >= b.length) return null; x = b[i++]; v += (x & 127) * m; m *= 128; } while (x & 128);
    return [v, i];
  }

  /** opts: { url, clientId, topic, sessionExpiry, onMessage(text), onState(up) } */
  function Mqtt(opts) {
    this.o = opts; this.up = false; this.on = false; this.ws = null; this.buf = new Uint8Array(0);
    this.pid = 0; this.waiting = {}; this.fails = 0; this.lastRx = 0;
  }
  Mqtt.prototype.start = function () {
    var self = this;
    this.on = true; this.connect();
    this.timer = setInterval(function () { self.tick(); }, 5000);
  };
  Mqtt.prototype.stop = function () {
    this.on = false; clearInterval(this.timer); clearTimeout(this.rt);
    if (this.up) this.raw(packet(0xE0, [0, 5, 0x11].concat(u32(0))));   // DISCONNECT, drop the session
    this.close();
  };
  Mqtt.prototype.raw = function (b) { try { if (this.ws && this.ws.readyState === 1) { this.ws.send(b); return true; } } catch (e) {} return false; };
  Mqtt.prototype.close = function () {
    var ws = this.ws; this.ws = null;
    clearTimeout(this.ct);
    if (ws) try { ws.close(); } catch (e) {}
    if (this.up) { this.up = false; this.o.onState(false); }
  };
  Mqtt.prototype.connect = function () {
    if (!this.on) return;
    var self = this, ws;
    clearTimeout(this.rt); this.close(); this.buf = new Uint8Array(0);
    try { ws = new WebSocket(this.o.url, 'mqtt'); } catch (e) { this.retry(); return; }
    this.ws = ws; ws.binaryType = 'arraybuffer'; this.lastRx = Date.now();
    this.ct = setTimeout(function () { if (ws === self.ws && !self.up) self.lost(); }, 8000);
    ws.onopen = function () {
      if (ws !== self.ws) return;
      var props = [0x11].concat(u32(self.o.sessionExpiry));
      self.raw(packet(0x10, str('MQTT').concat([5, 0], u16(30), vint(props.length), props, str(self.o.clientId))));
    };
    ws.onmessage = function (e) { if (ws === self.ws) self.feed(new Uint8Array(e.data)); };
    ws.onclose = ws.onerror = function () { if (ws === self.ws) self.lost(); };
  };
  Mqtt.prototype.lost = function () { this.close(); this.fails++; this.retry(); };
  Mqtt.prototype.retry = function () {
    var self = this;
    if (!this.on) return;
    clearTimeout(this.rt);
    this.rt = setTimeout(function () { self.connect(); }, Math.min(1000 * Math.pow(2, this.fails), 20000) * (0.75 + Math.random() / 2));
  };
  Mqtt.prototype.tick = function () {
    if (!this.up) return;
    var idle = Date.now() - this.lastRx;
    if (idle > 35000) this.lost(); else if (idle > 15000) this.raw(new Uint8Array([0xC0, 0]));
  };
  /** Page is back (unlock, network change): the old socket may be dead without telling us. */
  Mqtt.prototype.resume = function () {
    var self = this, t = Date.now();
    if (!this.on) return;
    if (!this.up) { if (!this.ws || t - this.lastRx > 4000) { this.fails = 0; this.connect(); } return; }
    if (t - this.lastRx < 3000) return;
    this.raw(new Uint8Array([0xC0, 0]));
    setTimeout(function () { if (self.on && self.up && self.lastRx < t) { self.fails = 0; self.connect(); } }, 2000);
  };
  Mqtt.prototype.feed = function (chunk) {
    this.lastRx = Date.now();
    var b = new Uint8Array(this.buf.length + chunk.length); b.set(this.buf); b.set(chunk, this.buf.length);
    var i = 0;
    while (i < b.length) {
      var l = readVint(b, i + 1);
      if (!l || l[1] + l[0] > b.length) break;
      this.handle(b[i], b.subarray(l[1], l[1] + l[0]));
      i = l[1] + l[0];
    }
    this.buf = b.slice(i);
  };
  Mqtt.prototype.handle = function (head, p) {
    var type = head >> 4, id;
    if (type === 2) {                                              // CONNACK
      if (p[1] !== 0) { this.lost(); return; }
      this.raw(packet(0x82, u16(this.next()).concat([0], str(this.o.topic), [1])));
    } else if (type === 9) {                                       // SUBACK: ready
      if (p[p.length - 1] >= 128) { this.lost(); return; }
      clearTimeout(this.ct); this.fails = 0; this.up = true; this.o.onState(true);
    } else if (type === 3) {                                       // PUBLISH
      var qos = head >> 1 & 3, j = 2 + (p[0] << 8 | p[1]);
      if (qos) { id = [p[j], p[j + 1]]; j += 2; }
      var pl = readVint(p, j); j = pl[1] + pl[0];
      if (qos) this.raw(packet(0x40, id));
      this.o.onMessage(dec.decode(p.subarray(j)));
    } else if (type === 4) {                                       // PUBACK
      id = p[0] << 8 | p[1];
      var cb = this.waiting[id]; delete this.waiting[id];
      if (cb) cb(!(p.length > 2 && p[2] >= 128));
    } else if (type === 14) this.lost();                           // server DISCONNECT
  };
  Mqtt.prototype.next = function () { this.pid = this.pid % 65535 + 1; return this.pid; };
  /** QoS 1 publish; cb(true) once the broker confirms. The broker drops it after `expiry` seconds. */
  Mqtt.prototype.publish = function (topic, text, expiry, cb) {
    if (!this.up) return false;
    var id = this.next(), props = [0x02].concat(u32(expiry));
    if (cb) this.waiting[id] = cb;
    return this.raw(packet(0x32, str(topic).concat(u16(id), vint(props.length), props, Array.from(enc.encode(text)))));
  };

  /** Same thing over several brokers at once: one being down or slow changes nothing.
   *  Messages are JSON objects carrying a unique `n`; copies from other brokers are dropped. */
  function Relay(opts) {
    var self = this;
    this.seen = {}; this.links = []; this.wasUp = false; this.outbox = [];
    this.links = opts.brokers.map(function (url) {
      return new Mqtt({
        url: url, clientId: opts.clientId, topic: opts.topic, sessionExpiry: 600,
        onMessage: function (text) {
          var m; try { m = JSON.parse(text); } catch (e) { return; }
          if (!m || typeof m !== 'object' || typeof m.n !== 'string' || self.seen[m.n]) return;
          self.seen[m.n] = 1; opts.onMessage(m);
        },
        onState: function (up) {
          var link = this;
          if (up) self.outbox.forEach(function (f) { f(); });
          opts.onState(self.count() > 0, up, link);
        }
      });
    });
  }
  Relay.prototype.count = function () { return this.links.filter(function (l) { return l.up; }).length; };
  Relay.prototype.start = function () { this.links.forEach(function (l) { l.start(); }); };
  Relay.prototype.stop = function () { this.links.forEach(function (l) { l.stop(); }); };
  Relay.prototype.resume = function () { this.links.forEach(function (l) { l.resume(); }); };
  /** Sends on every connected broker (and on those that connect within `wait` ms).
   *  Resolves on the first broker confirmation, rejects if there is none in time. */
  Relay.prototype.send = function (topic, obj, expiry, wait) {
    var self = this, text = JSON.stringify(obj);
    return new Promise(function (resolve, reject) {
      var sent = [];
      function flush() {
        self.links.forEach(function (l, i) {
          if (!sent[i] && l.up) sent[i] = l.publish(topic, text, expiry, function (ok) { if (ok) resolve(); });
        });
      }
      self.outbox.push(flush); flush();
      setTimeout(function () { self.outbox.splice(self.outbox.indexOf(flush), 1); reject(new Error('timeout')); }, wait || 6000);
    });
  };
  root.Relay = Relay;
})(typeof window === 'undefined' ? globalThis : window);
