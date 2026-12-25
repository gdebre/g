# g

Static page (GitHub Pages) + two free public MQTT brokers (EMQX, HiveMQ) used in parallel as the relay.

- `index.html`, `style.css`, `app.js` — the page. `mqtt5.js` — small MQTT client. `config.js` — brokers and topics.
- `scripts/setup.mjs` — regenerates `config.js` with new random topics.
- `scripts/send.mjs` — send a command to every page from a computer.

Pages never receive commands sent before they opened; commands expire after 10 minutes.
ntfy.sh was dropped: since December 2026 it answers 403 "blocked" to messages published from web pages.
