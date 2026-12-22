import { defineConfig } from "vitest/config";
export default defineConfig({
  build: {
    rolldownOptions: {
      output: {
        codeSplitting: {
          groups: [
            { name: "graph", test: /node_modules[\\/](@xyflow|d3-)/ },
            { name: "schema", test: /node_modules[\\/]ajv/ },
          ],
        },
      },
    },
  },
  server: {
    strictPort: true,
    proxy: {
      "/api/v1": process.env.API_TARGET || "http://127.0.0.1:8000",
      "^/health/(ready|live)$":
        process.env.API_TARGET || "http://127.0.0.1:8000",
    },
  },
  test: { environment: "jsdom" },
});
