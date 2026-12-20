import { defineConfig } from "vitest/config";
export default defineConfig({
  server: {
    strictPort: true,
    proxy: {
      "^/health/(ready|live)$":
        process.env.API_TARGET || "http://127.0.0.1:8000",
    },
  },
  test: { environment: "jsdom" },
});
