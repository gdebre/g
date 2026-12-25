// Send a reveal from a computer (backup / testing) to every spectator page, and print the acknowledgements.
// Usage: node scripts/send.mjs "Brad Pitt"   (Node 22+)
import { readFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import '../mqtt5.js';
const C = JSON.parse(readFileSync(new URL('../config.js', import.meta.url), 'utf8').replace(/^window\.CFG = /, '').replace(/;\s*$/, ''));
const q = process.argv.slice(2).join(' ').trim();
if (!q) { console.error('usage: node scripts/send.mjs "Brad Pitt"'); process.exit(1); }
const n = randomBytes(9).toString('base64url');
const relay = new globalThis.Relay({
  brokers: C.brokers, clientId: 'g' + randomBytes(10).toString('hex'), topic: C.reply, onState() {},
  onMessage(m) { if (m.t === 'ack' && m.r === n) console.log('ack from', m.p, m.id); },
});
relay.start();
await new Promise((r) => setTimeout(r, 2500));
await relay.send(C.topic, { t: 'go', q, to: '', n }, 600).then(() => console.log('sent'), () => { console.error('not sent'); process.exitCode = 1; });
await new Promise((r) => setTimeout(r, 4000));
relay.stop();
process.exit();
