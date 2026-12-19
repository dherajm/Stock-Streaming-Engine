# Frontend Dashboard

React 19 + TypeScript + Vite + Recharts. It is a visualization layer only: it
talks to the API over REST and the `/ws/market` WebSocket, never to Kafka or
Redis.

Features:

- live market table (price, change %, volatility, z-score)
- price chart and rolling-volatility / z-score chart with threshold bands for
  the selected symbol
- instrument detail panel
- live volatility-alert feed
- system status (Redis, signals consumer, data age)
- connection indicator with automatic reconnect and exponential backoff

```bash
npm ci
npm run dev        # http://localhost:5173, proxies /api and /ws to API_PROXY_TARGET (default http://localhost:8000)
npm test           # vitest (store reducer)
npm run build      # tsc -b && vite build → dist/
```

The production image (`Dockerfile`) serves `dist/` with nginx and proxies
`/api` and `/ws` to the `api` service (`nginx.conf`).
