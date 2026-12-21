import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// In development the API runs on :8090 (docker compose) and Vite proxies to it.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/api": "http://localhost:8090",
      "/ws": { target: "ws://localhost:8090", ws: true },
    },
  },
});
