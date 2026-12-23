import { chromium } from "playwright";
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import assert from "node:assert/strict";

const project = process.env.COMPOSE_PROJECT_NAME;
assert(/^orchestra-task09-[a-z0-9-]+$/.test(project));
const run = process.env.DEMO_RUN;
assert(/^[0-9a-f-]{36}$/.test(run));
const base = "http://localhost:15173";
const docker = (...args) =>
  execFileSync("docker", args, {
    encoding: "utf8",
    timeout: 30000,
    stdio: ["ignore", "pipe", "ignore"],
  }).trim();
const browser = await chromium.launch(
  existsSync("C:/Program Files/Google/Chrome/Application/chrome.exe")
    ? { channel: "chrome" }
    : {},
);
try {
  const page = await browser.newPage();
  const stream = (r) =>
    r.url() === base + "/api/v1/executions/" + run + "/stream" && r.ok();
  await page.goto(base);
  await page
    .getByLabel("Email address", { exact: true })
    .fill(process.env.ADMIN_EMAIL);
  await page
    .getByLabel("Password", { exact: true })
    .fill(process.env.ADMIN_PASSWORD);
  await page.keyboard.press("Enter");
  await page.locator(".workspace").waitFor();
  const first = page.waitForResponse(stream);
  await page.goto(base + "/executions/" + run);
  const id = (await first).headers()["x-request-id"];
  assert(id);
  await page.getByText("Live", { exact: true }).waitFor();
  const replicas = docker("compose", "ps", "-q", "api").split(/\s+/);
  assert.equal(replicas.length, 2);
  const owner = replicas.find((c) =>
    docker("logs", "--tail", "100", c).includes(id),
  );
  assert(owner);
  assert.equal(
    docker(
      "inspect",
      "-f",
      '{{index .Config.Labels "com.docker.compose.project"}}',
      owner,
    ),
    project,
  );
  const started = Date.now();
  const next = page.waitForResponse(stream, { timeout: 25000 });
  docker("kill", owner);
  try {
    const reconnect = await next;
    const second = reconnect.headers()["x-request-id"];
    assert(second && second !== id);
    await page.getByText("Live", { exact: true }).waitFor();
    assert(
      docker(
        "logs",
        "--tail",
        "100",
        replicas.find((c) => c !== owner),
      ).includes(second),
    );
    console.log("SSE reconnected", Date.now() - started, "ms", id, second);
    const refresh = page.waitForResponse(
      (r) => r.url().endsWith("/auth/refresh") && r.ok(),
    );
    // Now deliberately miss every hint during retry and completion.
    await page.route("**/executions/" + run + "/stream", (route) =>
      route.abort(),
    );
    await page.reload();
    await refresh;
    await page.getByText("Polling · reconnecting", { exact: true }).waitFor();
  } finally {
    docker("start", owner);
  }
  await page
    .locator("summary")
    .filter({ hasText: "task.retry_scheduled" })
    .first()
    .waitFor({ timeout: 65000 });
  await page
    .getByText(/Attempt 2 \/ 3/)
    .first()
    .waitFor({ timeout: 35000 });
  await page
    .locator("main section .badge.SUCCEEDED")
    .first()
    .waitFor({ timeout: 50000 });
  await page
    .locator("summary")
    .filter({ hasText: "workflow.succeeded" })
    .first()
    .waitFor();
  await page.screenshot({
    path: "frontend/test-results/recovery-polling.png",
    fullPage: true,
  });
  console.log("Polling restored terminal state, history and second attempt");
} finally {
  await browser.close();
}
