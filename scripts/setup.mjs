// Regenerates config.js with fresh random relay topics (use it if the topics ever leak or get spammed).
// Usage: node scripts/setup.mjs
import { randomInt } from 'node:crypto';
import { writeFileSync } from 'node:fs';
const alphabet = 'abcdefghijkmnpqrstuvwxyz23456789';
const randStr = (n) => Array.from({ length: n }, () => alphabet[randomInt(alphabet.length)]).join('');
const cfg = { brokers: ['wss://broker.emqx.io:8084/mqtt','wss://broker.hivemq.com:8884/mqtt'], topic: 'q' + randStr(31), reply: 'r' + randStr(31) };
writeFileSync(new URL('../config.js', import.meta.url), 'window.CFG = ' + JSON.stringify(cfg, null, 2) + ';\n');
console.log('config.js written with new topics. Commit and push to deploy.');
