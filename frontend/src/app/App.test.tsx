import { it, expect, vi, afterEach } from "vitest";
import {
  render,
  screen,
  fireEvent,
  cleanup,
  waitFor,
} from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { App } from "./App";
import { clear, client, read, write, logout, refresh } from "../lib/api";
afterEach(() => {
  cleanup();
  clear();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  localStorage.clear();
  document.cookie = "csrf=;max-age=0";
});
const user = { id: "test", role: "OPERATOR", display_name: "Test operator" };
const ok = (v: unknown, status = 200) =>
  new Response(JSON.stringify(v), { status });
function start(path = "/") {
  render(
    <MemoryRouter initialEntries={[path]}>
      <App />
    </MemoryRouter>,
  );
}
it("keeps a protected deep link behind login and supports keyboard submission", async () => {
  const fetch = vi.fn(async (path: string) =>
    ok(path.endsWith("login") ? { user, access_token: "private" } : user),
  );
  vi.stubGlobal("fetch", fetch);
  start("/users");
  const password = screen.getByLabelText("Password");
  fireEvent.click(screen.getByLabelText("Show password"));
  expect(password.getAttribute("type")).toBe("text");
  fireEvent.change(password, { target: { value: "test" } });
  fireEvent.change(screen.getByLabelText("Email address"), {
    target: { value: "test@example.com" },
  });
  fireEvent.submit(password.closest("form")!);
  expect(await screen.findByText("Administrator access required")).toBeTruthy();
  expect(screen.queryByText("Service Credentials")).toBeNull();
  // jsdom does not implement the native dialog methods.
  HTMLDialogElement.prototype.showModal = function () {
    this.open = true;
  };
  HTMLDialogElement.prototype.close = function () {
    this.open = false;
  };
  fireEvent.click(screen.getByRole("button", { name: "Account settings" }));
  expect(screen.getByRole("dialog").textContent).toContain("Test operator");
  fireEvent.click(screen.getByTitle("Light"));
  fireEvent.click(screen.getByRole("button", { name: "Close" }));
  expect(screen.getByTitle("Light").getAttribute("aria-pressed")).toBe("true");
  expect(JSON.stringify(localStorage)).not.toContain("private");
  expect(sessionStorage.length).toBe(0);
});
it("bootstraps, handles unknown routes and displays real readiness in each theme", async () => {
  document.cookie = "csrf=test";
  vi.stubGlobal(
    "fetch",
    vi.fn(async (path: string) =>
      ok(
        path.endsWith("refresh")
          ? { access_token: "access" }
          : path.endsWith("me")
            ? user
            : path.endsWith("ready")
              ? {
                  dependencies: {
                    postgres: "ok",
                    kafka: "ok",
                    storage: "ok",
                    valkey: "ok",
                  },
                }
              : path.endsWith("overview")
                ? {
                    counts: { workflows: 7 },
                    recent_execution_window_seconds: 86400,
                  }
                : { items: [] },
      ),
    ),
  );
  start("/unknown");
  fireEvent.click(await screen.findByText("Return to overview"));
  expect(await screen.findAllByText("connected")).toHaveLength(4);
  expect(screen.getByText("7")).toBeTruthy();
  expect(screen.queryByText("New workflow")).toBeNull();
  for (const name of ["Light", "Dark", "System"]) {
    fireEvent.click(screen.getByTitle(name));
    expect(document.documentElement.dataset.theme).toBe(name);
  }
});
it("rotates once for concurrent 401s and preserves preconditions", async () => {
  document.cookie = "csrf=test";
  const headers: Headers[] = [];
  let rotations = 0;
  vi.stubGlobal("fetch", async (path: string, o: RequestInit) => {
    const h = new Headers(o.headers);
    if (path.endsWith("refresh")) {
      rotations++;
      expect(h.get("X-CSRF-Token")).toBe("test");
      return ok({ access_token: "new" });
    }
    headers.push(h);
    return h.get("Authorization") === "Bearer new" ? ok({}) : ok({}, 401);
  });
  await Promise.all([write("one", {}, "PATCH", '"92"', "stable"), read("two")]);
  expect(rotations).toBe(1);
  expect(
    headers.filter(
      (h) =>
        h.get("If-Match") === '"92"' && h.get("Idempotency-Key") === "stable",
    ),
  ).toHaveLength(2);
});
it("does not replay an ambiguous mutation or discard cache on failed logout", async () => {
  client.setQueryData(["secret"], 7);
  const fetch = vi.fn().mockRejectedValue(new Error());
  vi.stubGlobal("fetch", fetch);
  await expect(write("executions", {})).rejects.toMatchObject({ status: 0 });
  expect(fetch).toHaveBeenCalledTimes(1);
  await expect(logout()).rejects.toThrow();
  expect(client.getQueryData(["secret"])).toBe(7);
});
it("clears cached data on revoked refresh", async () => {
  document.cookie = "csrf=test";
  client.setQueryData(["private"], 1);
  vi.stubGlobal("fetch", () => Promise.resolve(ok({}, 401)));
  await expect(refresh()).rejects.toMatchObject({ status: 401 });
  await waitFor(() => expect(client.getQueryData(["private"])).toBeUndefined());
});

it.each(["ADMIN", "DEVELOPER", "OPERATOR"])(
  "limits schedule and administration controls for %s",
  async (role) => {
    document.cookie = "csrf=test";
    vi.stubGlobal("fetch", async (path: string) =>
      ok(
        path.endsWith("refresh")
          ? { access_token: "access" }
          : path.endsWith("me")
            ? { ...user, role }
            : { items: [] },
      ),
    );
    start("/schedules");
    await screen.findByRole("heading", { name: "Schedules" });
    expect(!!screen.queryByRole("button", { name: "New schedule" })).toBe(
      role !== "OPERATOR",
    );
    expect(!!screen.queryByRole("link", { name: "Users" })).toBe(
      role === "ADMIN",
    );
  },
);

it("honors Retry-After across filtered reads without retrying the server", async () => {
  const fetch = vi.fn(
    async () =>
      new Response("{}", { status: 429, headers: { "Retry-After": "60" } }),
  );
  vi.stubGlobal("fetch", fetch);
  await expect(read("workers")).rejects.toMatchObject({ retry: 60 });
  await expect(read("workers?limit=20")).rejects.toMatchObject({ status: 429 });
  expect(fetch).toHaveBeenCalledTimes(1);
});

it("rejects a late replay after a session change without clearing the new cache", async () => {
  document.cookie = "csrf=test";
  let attempts = 0;
  vi.stubGlobal("fetch", async (path: string) => {
    if (path.endsWith("refresh")) return ok({ access_token: "rotated" });
    if (!attempts++) return ok({}, 401);
    clear();
    client.setQueryData(["current"], 1);
    return ok({ previous: true });
  });
  await expect(read("workers")).rejects.toMatchObject({ status: 401 });
  expect(client.getQueryData(["current"])).toBe(1);
});
