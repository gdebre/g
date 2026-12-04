// Send a signed command from a computer (backup / testing). Needs secret.local.json.
// Usage: node scripts/send.mjs "Brad Pitt"      |  node scripts/send.mjs --ping
import { webcrypto as crypto } from 'node:crypto';
import { readFileSync } from 'node:fs';
const S = JSON.parse(readFileSync(new URL('../secret.local.json', import.meta.url), 'utf8'));
const ping = process.argv[2] === '--ping';
const q = ping ? '' : process.argv.slice(2).join(' ').trim();
if (!ping && !q) { console.error('usage: node scripts/send.mjs "Brad Pitt"'); process.exit(1); }
const key = await crypto.subtle.importKey('jwk', { ...S.jwk, ext: true }, { name: 'ECDSA', namedCurve: 'P-256' }, false, ['sign']);
const m = { t: ping ? 'ping' : 'go', q, ts: Math.round(Date.now() / 1000), n: Buffer.from(crypto.getRandomValues(new Uint8Array(9))).toString('base64url') };
const sig = await crypto.subtle.sign({ name: 'ECDSA', hash: 'SHA-256' }, key, new TextEncoder().encode(['v1', m.t, m.q, m.ts, m.n].join('|')));
m.s = Buffer.from(sig).toString('base64url');
const r = await fetch(`https://ntfy.sh/${S.topic}${ping ? '?cache=no' : ''}`, { method: 'POST', body: JSON.stringify(m) });
console.log(r.status, await r.text());
// Show acknowledgements for 5 s
const ctl = new AbortController(); setTimeout(() => ctl.abort(), 5000);
try {
  const res = await fetch(`https://ntfy.sh/${S.reply}/json?since=${m.ts - 1}`, { signal: ctl.signal });
  const dec = new TextDecoder();
  for await (const chunk of res.body) for (const line of dec.decode(chunk).split('\n')) {
    if (!line.trim()) continue; const d = JSON.parse(line); if (d.event !== 'message') continue;
    const x = JSON.parse(d.message); if (x.n === m.n) console.log(x.t, 'from', x.p, x.id);
  }
} catch {}
