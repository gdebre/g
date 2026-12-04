// Send a reveal from a computer (backup / testing) to every spectator page, and print the acknowledgements.
// Usage: node scripts/send.mjs "Brad Pitt"
import { readFileSync, } from 'node:fs';
import { randomBytes } from 'node:crypto';
const C = JSON.parse(readFileSync(new URL('../config.js', import.meta.url), 'utf8').replace(/^window\.CFG = /, '').replace(/;\s*$/, ''));
const q = process.argv.slice(2).join(' ').trim();
if (!q) { console.error('usage: node scripts/send.mjs "Brad Pitt"'); process.exit(1); }
const m = { t: 'go', q, to: '', ts: Math.round(Date.now() / 1000), n: randomBytes(9).toString('base64url') };

// Listen for acknowledgements first (they are not cached by the relay), then publish.
const ctl = new AbortController();
setTimeout(() => ctl.abort(), 7000);
const acks = fetch(`${C.server}/${C.reply}/json`, { signal: ctl.signal }).then(async (res) => {
  const dec = new TextDecoder();
  let buf = '';
  for await (const chunk of res.body) {
    buf += dec.decode(chunk, { stream: true });
    let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, i); buf = buf.slice(i + 1);
      if (!line.trim()) continue;
      const d = JSON.parse(line);
      if (d.event !== 'message') continue;
      try { const x = JSON.parse(d.message); if (x.n === m.n) console.log(x.t, 'from', x.p, x.id); } catch {}
    }
  }
}).catch(() => {});
await new Promise((r) => setTimeout(r, 1000));
const r = await fetch(`${C.server}/${C.topic}`, { method: 'POST', body: JSON.stringify(m) });
console.log('published:', r.status);
await acks;
