import { defineConfig } from "@playwright/test";

const baseURL = process.env.PRODUCTION_E2E_BASE_URL;
if (!baseURL) throw new Error("PRODUCTION_E2E_BASE_URL must be injected by the Go production acceptance");

export default defineConfig({
  testDir: "./e2e",
  testMatch: "production-full-flow.spec.ts",
  fullyParallel: false,
  forbidOnly: true,
  retries: 0,
  workers: 1,
  reporter: [["list"]],
  use: { baseURL, ignoreHTTPSErrors: true, trace: "off" },
});
