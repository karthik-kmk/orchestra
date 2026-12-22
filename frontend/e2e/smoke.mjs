import { chromium } from "playwright";
import AxeBuilder from "@axe-core/playwright";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { existsSync } from "node:fs";
import { randomUUID } from "node:crypto";
const browser = await chromium.launch(
  existsSync("C:/Program Files/Google/Chrome/Application/chrome.exe")
    ? { channel: "chrome" }
    : {},
);
const ctx = await browser.newContext({
  viewport: { width: 1440, height: 960 },
  acceptDownloads: true,
});
const page = await ctx.newPage();
page.setDefaultTimeout(9000);
const base = "http://localhost:" + process.env.UI_PORT;
const name = "Statistics · " + randomUUID().slice(0, 6);
const btn = (name) => page.getByRole("button", { name, exact: true });
const click = (name) => btn(name).click();
const label = (name) => page.getByLabel(name, { exact: true });
const visit = async (path) => {
  await page.goto(base + path);
  await page.locator("main h1").first().waitFor();
};
const nav = async (path) => {
  await page.locator('nav a[href="' + path + '"]').click();
  await page.waitForURL(base + path);
};
const snap = async (key) => {
  await page.waitForTimeout(430);
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth - innerWidth,
  );
  await page.screenshot({
    path: "frontend/test-results/" + key + ".png",
    fullPage: true,
    mask: key === "login" ? [] : [page.locator("input[type=password]")],
  });
  assert(overflow <= 1, "overflow " + key + " " + overflow);
  console.log("SCREEN", key);
};
async function axe(key) {
  const result = await new AxeBuilder({ page })
    .withTags(["wcag2a", "wcag2aa", "wcag21aa"])
    .analyze();
  assert.equal(
    result.violations.length,
    0,
    JSON.stringify(result.violations.map((v) => v.id)),
  );
  console.log(
    "ACCESS",
    key,
    JSON.stringify(
      result.violations.map((v) => [v.id, v.nodes.length, v.nodes[0].target]),
    ),
  );
}
const accept = () => page.once("dialog", (d) => d.accept());
page.on("pageerror", (e) => console.log("PAGE ERROR", e.message.slice(0, 120)));
page.on("response", (r) => {
  if (r.status() >= 400)
    console.log("HTTP", r.status(), new URL(r.url()).pathname);
});
async function login(email, password) {
  await label("Email address").fill(email);
  await label("Password").fill(password);
  await page.keyboard.press("Enter");
  await page.locator(".workspace").waitFor();
}
let sensitive = false;
try {
  await visit("/");
  await snap("login");
  await axe("login");
  await login(process.env.ADMIN_EMAIL, process.env.ADMIN_PASSWORD);
  await page.locator(".metrics").waitFor();
  await click("Account settings");
  const account = page.getByRole("dialog", { name: "Account settings" });
  await account.getByText(process.env.ADMIN_EMAIL, { exact: true }).waitFor();
  await account.getByText(/Role admin/i).waitFor();
  await account.getByTitle("Light").click();
  assert.equal(await page.locator("html").getAttribute("data-theme"), "Light");
  await snap("account");
  await page.keyboard.press("Escape");
  await account.waitFor({ state: "detached" });
  const refreshed = page.waitForResponse(
    (r) => r.url().endsWith("/auth/refresh") && r.ok(),
  );
  await page.reload();
  await refreshed;
  await page.locator(".metrics").waitFor();
  assert.equal(
    await page
      .getByTitle("Light", { exact: true })
      .getAttribute("aria-pressed"),
    "true",
  );
  await page.getByTitle("Dark", { exact: true }).click();
  console.log("ACCOUNT and session bootstrap passed");
  await page.getByRole("link", { name: "New workflow" }).click();
  await label("Workflow name").fill(name);
  await click("Create draft");
  await page.locator(".palette").waitFor();
  const flowPath = new URL(page.url()).pathname;
  const add = async (key) =>
    page
      .locator(".palette button")
      .filter({ hasText: "demo." + key })
      .click();
  const dep = async (id) =>
    page
      .locator(".inspector select")
      .filter({ hasText: "Add upstream task" })
      .selectOption(id);
  const map = async (key, path) => {
    await label(key + " mapping").selectOption("Reference");
    await label(key + " source").selectOption("${" + path + "}");
  };
  await label("Parameter name").fill("count");
  await label("Parameter type").selectOption("integer");
  await click("Add parameter");
  await add("generate_numbers");
  await map("count", "workflow.inputs.count");
  for (const id of ["sum_numbers", "count_numbers"]) {
    await add(id);
    await dep("generate_numbers");
    await map("numbers", "tasks.generate_numbers.output");
  }
  await add("combine_statistics");
  for (const k of ["total", "count"]) {
    const id = k === "total" ? "sum_numbers" : "count_numbers";
    await dep(id);
    await map(k, "tasks." + id + ".output");
  }
  await page.getByText("Node condition", { exact: true }).click();
  await page
    .locator(".inspector details[open] button")
    .filter({ hasText: "Add condition" })
    .click();
  await label("Operator").selectOption("gte");
  await label("Operand 1").selectOption("${tasks.count_numbers.output}");
  await page.locator(".inspector details[open] textarea").first().fill("1");
  await page.getByText("Node condition", { exact: true }).click();
  await click("Auto layout");
  const positions = () =>
    page
      .locator(".react-flow__node")
      .evaluateAll((nodes) => nodes.map((n) => n.style.transform));
  await click("Save draft");
  await page.getByText("Draft saved").waitFor();
  const layout = await positions();
  assert.equal(layout.length, 4);
  await page.reload();
  await page.locator(".step").first().waitFor();
  await label("Inspect task").selectOption("combine_statistics");
  assert.deepEqual(await positions(), layout);
  await click("Validate");
  await page.locator(".editor .badge.VALID").first().waitFor();
  await snap("editor-dark");
  await axe("editor");
  await page.getByTitle("Light", { exact: true }).click();
  await snap("editor-light");
  await page.getByTitle("Dark", { exact: true }).click();
  accept();
  await click("Publish");
  await page.getByText("Published version 1").waitFor();
  await label("Workflow version").selectOption("1");
  await click("Run");
  await label("count").fill("10");
  await click("Start execution");
  await page.waitForURL("**/executions/*");
  const runPath = new URL(page.url()).pathname;
  console.log("RUN", runPath);
  await page
    .locator("main section .badge.SUCCEEDED")
    .first()
    .waitFor({ timeout: 75000 });
  await label("Select task").selectOption("combine_statistics");
  const result = JSON.parse(
    await page.locator(".inspector pre").first().innerText(),
  );
  assert.deepEqual(result, { count: 10, total: 55, mean: 5.5 });
  console.log("OUTPUT", result);
  await snap("execution");
  await axe("execution");
  await click("Attempts");
  await page.getByText("View logs").first().click();
  await page.locator(".logs").waitFor();
  const download = async (title) => {
    const pending = page.waitForEvent("download");
    await click(title);
    return readFileSync(await (await pending).path());
  };
  const upload = async (filename, buffer) => {
    await visit("/workflows");
    await click("Import");
    await label("Workflow name").fill(name + " " + filename);
    await page.locator("input[type=file]").setInputFiles({
      name: filename,
      mimeType: "application/octet-stream",
      buffer,
    });
    await click("Create draft");
    await page.locator(".step").first().waitFor();
  };
  for (const fmt of ["JSON", "YAML"]) {
    await visit(flowPath);
    await click("Manage");
    await upload("copy." + fmt.toLowerCase(), await download("Export " + fmt));
    assert.equal(await page.locator(".step").count(), 4);
  }
  await label("Inspect task").selectOption("combine_statistics");
  accept();
  await btn("Disconnect").first().click();
  assert.equal(await btn("Disconnect").count(), 1);
  accept();
  await click("Delete task");
  await click("Save draft");
  await page.getByText("Draft saved").waitFor();
  await page.reload();
  await page.locator(".step").first().waitFor();
  assert.equal(await page.locator(".step").count(), 3);
  console.log("IMPORT EXPORT and removal passed");
  await visit(flowPath);
  await label("Parameter name").fill("local_edit");
  await click("Add parameter");
  const peer = await ctx.newPage();
  await peer.goto(base + flowPath);
  await peer.getByLabel("Parameter name").fill("remote_edit");
  await peer.getByText("Add parameter", { exact: true }).click();
  await peer.getByText("Save draft", { exact: true }).click();
  await peer.getByText("Draft saved").waitFor();
  await peer.close();
  await click("Save draft");
  await click("Compare server draft");
  await page.getByText("local_edit", { exact: false }).first().waitFor();
  accept();
  await click("Reapply local changes");
  await click("Save draft");
  await page.getByText("Draft saved").waitFor();
  console.log("CONFLICT passed");
  const launch = async (definition) => {
    await upload(
      definition.name + ".json",
      Buffer.from(JSON.stringify(definition)),
    );
    accept();
    await click("Publish");
    await page.getByText("Published version 1").waitFor();
    await label("Workflow version").selectOption("1");
    await click("Run");
    await click("Start execution");
    await page.waitForURL("**/executions/*");
  };
  const done = (state) =>
    page
      .locator("main section .badge." + state)
      .first()
      .waitFor({ timeout: 60000 });
  await launch(
    JSON.parse(readFileSync("examples/custom_tasks/report.json", "utf8"))
      .definition,
  );
  await done("SUCCEEDED");
  await label("Select task").selectOption("report");
  const csv = await download("Download artifact");
  assert.equal(csv.length, 134290);
  console.log("ARTIFACT", csv.length);
  await launch({
    name: "Retry",
    tasks: [
      {
        id: "failure",
        type: "builtin.fail",
        task_version: "1.0.0",
        inputs: { retryable: true },
        retry: {
          max_attempts: 2,
          initial_delay_seconds: 1,
          max_delay_seconds: 2,
          jitter: false,
          backoff: "exponential",
        },
      },
    ],
  });
  await done("FAILED");
  await label("Select task").selectOption("failure");
  await click("Attempts");
  await page.getByText("View logs").nth(1).waitFor();
  console.log("RETRY passed");
  await launch({
    name: "Cancel",
    tasks: [
      {
        id: "delay",
        type: "builtin.delay",
        task_version: "1.0.0",
        inputs: { seconds: 20 },
      },
    ],
  });
  await click("Cancel");
  await click("Request cancellation");
  await done("CANCELLED");
  const prior = page.url();
  await click("Rerun");
  await click("Submit rerun");
  await page.waitForURL((url) => url.href !== prior);
  await done("SUCCEEDED");
  console.log("CANCEL RERUN passed");
  await nav("/");
  await page.locator(".metrics").waitFor();
  await snap("overview");
  await axe("overview");
  await nav("/schedules");
  await click("New schedule");
  await label("Name").fill(name);
  await label("Workflow").selectOption({ label: name });
  await label("Published version").selectOption({ index: 1 });
  await label("count").fill("10");
  await label("Run time").fill(new Date(Date.now() + 6500).toISOString());
  await click("Create schedule");
  await page.waitForURL("**/schedules/*");
  await page.getByText("Occurrence history").waitFor();
  await page.locator("td a").first().waitFor({ timeout: 24000 });
  await snap("schedule");
  await click("Edit");
  await label("Schedule type").selectOption("CRON");
  await click("Save schedule");
  await page.locator("dialog").waitFor({ state: "detached" });
  await page.getByText(/Revision 2/).waitFor();
  accept();
  await click("Disable");
  await btn("Enable").waitFor();
  accept();
  await click("Archive");
  await page.waitForURL("**/schedules");
  await nav("/workers");
  await page.getByText("statistics-count", { exact: true }).waitFor();
  await snap("workers");
  await nav("/users");
  await click("New user");
  const email = randomUUID() + "@example.com",
    password = randomUUID();
  await label("Display name").fill("Test operator");
  await label("Email").fill(email);
  await page.locator("[name=password]").fill(password);
  await click("Create user");
  const user = page.locator("tr").filter({ hasText: email });
  await user.getByText("Edit").click();
  await label("Display name").fill("Operator updated");
  await click("Update user");
  await page.getByText("Operator updated").waitFor();
  await snap("users");
  await nav("/credentials");
  await click("New credential");
  await label("Name").fill(name);
  await label("worker:register").check();
  await label("Namespaces").fill("demo");
  sensitive = true;
  await click("Issue credential");
  await click("Done");
  sensitive = false;
  const row = page.locator("tr").filter({ hasText: name });
  accept();
  await row.getByText("Revoke").click();
  await row.getByText(/Revoked/).waitFor();
  await nav("/audit");
  await page.locator("tbody").waitFor();
  await snap("audit");
  for (const width of [1440, 1024, 390]) {
    await page.setViewportSize({ width, height: 900 });
    for (const theme of ["Dark", "Light"]) {
      await page.getByTitle(theme, { exact: true }).click();
      for (const [key, path] of Object.entries({
        overview: "/",
        editor: flowPath,
        execution: runPath,
        schedules: "/schedules",
        workers: "/workers",
        admin: "/users",
        library: "/tasks",
      })) {
        await visit(path);
        if (key === "editor") {
          await label("Inspect task").selectOption("combine_statistics");
        }
        if (key === "execution")
          await label("Select task").selectOption("combine_statistics");
        await snap(key + "-" + theme + "-" + width);
      }
    }
  }
  await click("Navigation");
  await page.getByRole("button", { name: "Close navigation" }).waitFor();
  await page.keyboard.press("Escape");
  assert(
    await btn("Navigation").evaluate((el) => el === document.activeElement),
  );
  await page.setViewportSize({ width: 1440, height: 960 });
  await click("Sign out");
  await login(email, password);
  assert.equal(await page.locator('nav a[href="/users"]').count(), 0);
  await visit("/users");
  await page.getByText("Administrator access required").waitFor();
  await visit(flowPath);
  assert.equal(await btn("Publish").count(), 0);
  await visit("/schedules");
  assert.equal(await btn("New schedule").count(), 0);
  await visit("/workers");
  await page.getByText("statistics-count", { exact: true }).click();
  accept();
  await click("Drain worker");
  await page.locator(".badge.DRAINING").waitFor();
  assert.deepEqual(
    await page.evaluate(() =>
      Object.keys(localStorage).filter(
        (k) => !["theme", "compact"].includes(k),
      ),
    ),
    [],
  );
  // Remove authorization from one request to exercise a real API 401 and cookie rotation.
  const path = "**/api/v1/overview";
  let rotations = 0;
  page.on("request", (r) => {
    if (r.url().endsWith("/auth/refresh")) rotations++;
  });
  await page.route(
    path,
    async (route) => {
      const headers = route.request().headers();
      delete headers.authorization;
      await route.continue({ headers });
    },
    { times: 1 },
  );
  const rejected = page.waitForResponse(
    (r) => r.url().endsWith("/overview") && r.status() === 401,
  );
  await nav("/");
  await rejected;
  await page.locator(".metrics").waitFor();
  assert.equal(rotations, 1);
  console.log("AUTH 401 refresh and replay passed");
  // Inject only the rate-limit response. Recovery must fetch the real overview.
  let requests = 0;
  await page.route(path, async (route) => {
    requests++;
    if (requests === 1)
      await route.fulfill({
        status: 429,
        headers: { "Retry-After": "4" },
        json: {},
      });
    else await route.continue();
  });
  await page
    .locator("main button")
    .filter({ hasText: "Updated" })
    .first()
    .click();
  await page.getByRole("alert").filter({ hasText: "Retry after" }).waitFor();
  await click("Try again");
  await page.waitForTimeout(250);
  assert.equal(requests, 1);
  await page.waitForTimeout(4100);
  await click("Try again");
  await page.getByRole("alert").waitFor({ state: "detached" });
  assert.equal(requests, 2);
  await page.unroute(path);
  console.log("TRANSPORT Retry-After passed");
  await click("Account settings");
  await account.getByText(/Role operator/i).waitFor();
  await account.getByRole("button", { name: "Sign out" }).click();
  await btn("Sign in").waitFor();
  await page.reload();
  await btn("Sign in").waitFor();
  console.log("UI PASSED");
} catch (e) {
  console.log(
    "FAILED",
    String(e).split("\n").slice(0, 4).join(" "),
    e.stack?.match(/smoke.mjs:\d+/g),
  );
  if (!sensitive) await snap("failure");
  process.exitCode = 1;
} finally {
  await browser.close();
}
