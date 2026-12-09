# BTC 15-Min Predictor V2.1

One page (`index.html`) plus a small backend (`server.js`, no dependencies) that relays
market data browsers often can't fetch directly (CORS and sandbox limits).

## Run on your computer
1. Install Node.js 22 or newer.
2. In this folder run `node server.js`.
3. Open http://localhost:8080 in a browser.
4. On an iPhone on the same Wi-Fi, open `http://<your computer's local IP>:8080` in Safari.

## Host it (works anywhere, including iPhone Safari)
Render (free tier): push this folder to a GitHub repo, then choose **New > Blueprint** in Render
and pick the repo. `render.yaml` sets everything up. Open the `https://…onrender.com` address it gives you,
then use Safari's Share > Add to Home Screen.
Any Docker host works too: `docker build -t btc15 . && docker run -p 8080:8080 btc15`.
Note: Render's free tier sleeps after inactivity. The first load can take ~1 minute, and history
re-downloads after a restart (~30-60 s).

## What the backend does
- Live price: Coinbase WebSocket, then Kraken WebSocket, then Coinbase/Kraken REST polling,
  with timeouts and exponential backoff. Streamed to the page over `/api/stream` (Server-Sent Events).
- History: 90 days of 5-min and 7 days of 1-min Coinbase candles, cached in memory and refreshed every
  5 minutes (Kraken fallback: latest 720 bars).
- Kalshi: `/api/kalshi` relays Kalshi's public market list for series KXBTC15M (no API key needed).
- Diagnostics: `/api/diag`.

## Test mode
`MOCK=1 node server.js` serves synthetic prices and a fake Kalshi market for offline testing.
Everything in that mode is labelled MOCK in the page and never logged to the performance record.

## Settlement note
Kalshi KXBTC15M settles on the CF Benchmarks Bitcoin Real Time Index: the 60-second average before
close vs the 60-second average before open. This app has no CF Benchmarks feed. It uses Kalshi's
published target and approximates the index with Coinbase/Kraken, so small differences are possible.
Not financial advice. The app never places real orders.
