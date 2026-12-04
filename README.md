# g

Static page (GitHub Pages) + [ntfy.sh](https://ntfy.sh) relay.

- `index.html`, `style.css`, `app.js` — the page. `config.js` — relay server and topics.
- `scripts/setup.mjs` — regenerates `config.js` with new random topics.
- `scripts/send.mjs` — send a command to every page from a computer.

Pages ignore commands sent before they opened, commands older than 10 minutes, and re-sent copies.
