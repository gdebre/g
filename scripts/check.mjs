// Offline check: PIN decrypts the shipped key, and a signature made with it verifies with the public key.
import { webcrypto as crypto } from 'node:crypto';
import { readFileSync } from 'node:fs';
const root = new URL('..', import.meta.url);
const C = JSON.parse(readFileSync(new URL('config.js', root), 'utf8').replace(/^window\.CFG = /, '').replace(/;\s*$/, ''));
const S = JSON.parse(readFileSync(new URL('secret.local.json', root), 'utf8'));
const u = (s) => Buffer.from(s, 'base64url');
const e = new TextEncoder();
const base = await crypto.subtle.importKey('raw', e.encode(S.pin), 'PBKDF2', false, ['deriveKey']);
const k = await crypto.subtle.deriveKey({ name: 'PBKDF2', hash: 'SHA-256', salt: u(C.enc.salt), iterations: C.enc.iter }, base, { name: 'AES-GCM', length: 256 }, false, ['decrypt']);
const d = new TextDecoder().decode(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u(C.enc.iv) }, k, u(C.enc.ct)));
if (d !== S.jwk.d) throw new Error('decrypt mismatch');
const priv = await crypto.subtle.importKey('jwk', { kty: 'EC', crv: 'P-256', x: C.pub.x, y: C.pub.y, d, ext: true }, { name: 'ECDSA', namedCurve: 'P-256' }, false, ['sign']);
const pub = await crypto.subtle.importKey('jwk', { kty: 'EC', crv: 'P-256', x: C.pub.x, y: C.pub.y, ext: true }, { name: 'ECDSA', namedCurve: 'P-256' }, false, ['verify']);
const msg = e.encode('v1|go|Brad Pitt|123|abc');
const sig = await crypto.subtle.sign({ name: 'ECDSA', hash: 'SHA-256' }, priv, msg);
console.log('decrypt ok, sig len', sig.byteLength, 'verify', await crypto.subtle.verify({ name: 'ECDSA', hash: 'SHA-256' }, pub, sig, msg));
// wrong PIN must fail
const b2 = await crypto.subtle.importKey('raw', e.encode('000000'), 'PBKDF2', false, ['deriveKey']);
const k2 = await crypto.subtle.deriveKey({ name: 'PBKDF2', hash: 'SHA-256', salt: u(C.enc.salt), iterations: C.enc.iter }, b2, { name: 'AES-GCM', length: 256 }, false, ['decrypt']);
try { await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u(C.enc.iv) }, k2, u(C.enc.ct)); console.log('WRONG PIN ACCEPTED'); } catch { console.log('wrong PIN rejected'); }
