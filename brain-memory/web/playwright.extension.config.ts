import { defineConfig } from "@playwright/test";
export default defineConfig({
  testDir: "./extension-tests",
  timeout: 60000,
  workers: 1,
  webServer: {
    command: "uv run --frozen --project .. python ../tests/capture_server.py",
    url: "http://127.0.0.1:8823/api/bootstrap",
    reuseExistingServer: false,
    timeout: 30000,
    gracefulShutdown: { signal: "SIGTERM", timeout: 5000 },
  },
});
