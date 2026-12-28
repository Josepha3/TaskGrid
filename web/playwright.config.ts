import { defineConfig } from "@playwright/test";

// Expects a running API and worker with DEMO_ENABLED=true and the built
// dashboard. See scripts/e2e.sh.
export default defineConfig({
  testDir: "e2e",
  timeout: 45_000,
  expect: { timeout: 15_000 },
  workers: 1,
  use: { baseURL: process.env.BASE_URL ?? "http://127.0.0.1:8080", trace: "retain-on-failure" },
});
