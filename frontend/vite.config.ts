import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

// The dashboard talks only to the API service (never Kafka or Redis).
// In development, Vite proxies REST and WebSocket traffic to the API.
const apiTarget = process.env.API_PROXY_TARGET ?? "http://localhost:8000";

export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/api": { target: apiTarget, changeOrigin: true },
      "/ws": { target: apiTarget.replace(/^http/, "ws"), ws: true },
    },
  },
  test: {
    environment: "node",
  },
});
