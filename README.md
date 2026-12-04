# g

Static page (GitHub Pages) + [ntfy.sh](https://ntfy.sh) relay.

- `index.html`, `style.css`, `app.js` — the page. `config.js` — public relay/topic/public-key config (generated).
- `scripts/setup.mjs` — regenerates `config.js` and the git-ignored `secret.local.json` (rotates key, code and topics).
- `scripts/check.mjs` — offline crypto self-check. `scripts/send.mjs` — send a signed command from a computer.

Commands are ECDSA P-256 signed; pages ignore unsigned, replayed (signed time vs relay time) or stale ones.
