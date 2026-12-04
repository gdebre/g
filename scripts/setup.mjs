// Generates config.js (public, committed) and secret.local.json (PIN + private key, git-ignored).
// Usage: node scripts/setup.mjs [--force]
import { webcrypto as crypto, randomInt } from 'node:crypto';
import { existsSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');
const secretPath = join(root, 'secret.local.json');
if (existsSync(secretPath) && !process.argv.includes('--force')) {
  console.error('secret.local.json already exists; pass --force to rotate keys, PIN and topic.');
  process.exit(1);
}

const b64u = (b) => Buffer.from(b).toString('base64url');
const ITER = 600000;
const alphabet = 'abcdefghijkmnpqrstuvwxyz23456789';
const randStr = (n) => Array.from({ length: n }, () => alphabet[randomInt(alphabet.length)]).join('');

const pin = String(randomInt(0, 1e6)).padStart(6, '0');
const topic = 'q' + randStr(31);
const reply = 'r' + randStr(31);

const kp = await crypto.subtle.generateKey({ name: 'ECDSA', namedCurve: 'P-256' }, true, ['sign', 'verify']);
const jwk = await crypto.subtle.exportKey('jwk', kp.privateKey);

const salt = crypto.getRandomValues(new Uint8Array(16));
const iv = crypto.getRandomValues(new Uint8Array(12));
const base = await crypto.subtle.importKey('raw', new TextEncoder().encode(pin), 'PBKDF2', false, ['deriveKey']);
const aes = await crypto.subtle.deriveKey({ name: 'PBKDF2', hash: 'SHA-256', salt, iterations: ITER }, base,
  { name: 'AES-GCM', length: 256 }, false, ['encrypt']);
const ct = await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, aes, new TextEncoder().encode(jwk.d));

const cfg = {
  server: 'https://ntfy.sh',
  topic, reply,
  pub: { x: jwk.x, y: jwk.y },
  enc: { salt: b64u(salt), iv: b64u(iv), ct: b64u(ct), iter: ITER },
};
writeFileSync(join(root, 'config.js'), 'window.CFG = ' + JSON.stringify(cfg, null, 2) + ';\n');
writeFileSync(secretPath, JSON.stringify({ pin, jwk: { kty: 'EC', crv: 'P-256', x: jwk.x, y: jwk.y, d: jwk.d }, topic, reply }, null, 2) + '\n');
console.log('config.js written. PIN:', pin);
