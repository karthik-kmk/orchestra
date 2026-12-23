import { QueryClient, useQuery } from "@tanstack/react-query";
import { useState, useRef } from "react";
import type { components } from "../types/api";
export type S = components["schemas"];
export type Obj = S["Object"];
export type Page<T> = {
  items: T[];
  next_cursor: string | null;
  has_more: boolean;
};
export const client = new QueryClient({
  defaultOptions: {
    queries: {
      retry: false,
      staleTime: 5000,
      gcTime: 120000,
      refetchOnWindowFocus: true,
    },
  },
});
let token = "",
  epoch = 0,
  flight: Promise<void> | undefined;
const channel =
  typeof BroadcastChannel === "function"
    ? new BroadcastChannel("orchestra-session")
    : undefined;
// Share a server-requested pause across polling, focus refetches and manual retries.
const pauses = new Map<string, number>();
export const session = new EventTarget();
export function clear(notify = false) {
  epoch++;
  pauses.clear();
  token = "";
  flight = undefined;
  client.clear();
  session.dispatchEvent(new Event("end"));
  if (notify) channel?.postMessage("end");
}
channel?.addEventListener("message", () => clear());
export function csrf() {
  return document.cookie.match(/(?:^|; *)csrf=([^;]+)/)?.[1];
}
export class Problem extends Error {
  constructor(
    public status: number,
    message: string,
    public requestId = "",
    public retry = 0,
    public issues: S["Issue"][] = [],
  ) {
    super(message);
  }
}
const reasons: Record<number, string> = {
  401: "Session expired. Sign in again.",
  403: "You do not have permission for this action.",
  404: "Resource not found.",
  409: "Conflict. Check the current state and try again.",
  412: "This revision changed. Your edits are preserved. Compare or reload before saving.",
  422: "Check the submitted fields.",
  428: "Revision required. Reload the current version.",
  429: "Too many requests. Please wait.",
  503: "A dependency is unavailable. Check the current state before retrying.",
};
type Options = {
  stream?: boolean;
  method?: string;
  body?: unknown;
  etag?: string;
  key?: string;
  signal?: AbortSignal;
};
async function send(
  path: string,
  opt: Options = {},
  auth = true,
): Promise<Response> {
  const operation = (opt.method ?? "GET") + " " + path.split("?")[0];
  const remaining = (pauses.get(operation) ?? 0) - Date.now();
  if (remaining > 0)
    throw new Problem(429, reasons[429], "", Math.ceil(remaining / 1000));
  pauses.delete(operation);
  const headers: Record<string, string> = {};
  if (auth && token) headers.Authorization = "Bearer " + token;
  if (opt.body !== undefined) headers["Content-Type"] = "application/json";
  if (opt.etag) headers["If-Match"] = opt.etag;
  if (opt.key) headers["Idempotency-Key"] = opt.key;
  if (!auth && csrf()) headers["X-CSRF-Token"] = csrf()!;
  const signals = opt.stream ? [] : [AbortSignal.timeout(18000)];
  if (opt.signal) signals.push(opt.signal);
  let res: Response;
  try {
    res = await fetch(path.startsWith("/health/") ? path : "/api/v1/" + path, {
      method: opt.method ?? "GET",
      body: JSON.stringify(opt.body),
      credentials: "same-origin",
      cache: "no-store",
      signal: AbortSignal.any(signals),
      headers,
    });
  } catch {
    throw new Problem(
      0,
      "Connection interrupted. Check whether the action completed before retrying.",
    );
  }
  if (!res.ok) {
    const header = res.headers.get("Retry-After");
    const delay = header
      ? /^\d+$/.test(header)
        ? Number(header)
        : Math.ceil((Date.parse(header) - Date.now()) / 1000)
      : 0;
    const retry = Number.isFinite(delay) && delay > 0 ? delay : 0;
    if (retry) {
      for (const [key, until] of pauses)
        if (until <= Date.now()) pauses.delete(key);
      pauses.set(operation, Date.now() + retry * 1000);
    }
    const data = await res.json().catch(() => ({}));
    throw new Problem(
      res.status,
      [
        reasons[res.status] || "Request failed.",
        data.code?.replaceAll("_", " ").toLowerCase(),
      ]
        .filter(Boolean)
        .join(" "),
      data.request_id,
      retry,
      data.errors || [],
    );
  }
  return res;
}
async function locked<T>(fn: () => Promise<T>): Promise<T> {
  if (navigator.locks)
    return await navigator.locks.request("orchestra-auth", fn);
  return fn();
}
export async function signIn(email: string, password: string) {
  return locked(async () => {
    const result: S["AuthResponse"] = await (
      await send(
        "auth/login",
        { method: "POST", body: { email, password } },
        false,
      )
    ).json();
    clear(true);
    token = result.access_token;
    return result.user;
  });
}
export function refresh() {
  const start = epoch;
  if (!flight)
    flight = locked(async () => {
      if (start !== epoch || !csrf()) throw new Problem(401, reasons[401]);
      const result: S["AuthResponse"] = await (
        await send("auth/refresh", { method: "POST" }, false)
      ).json();
      if (start !== epoch) throw new Problem(401, reasons[401]);
      token = result.access_token;
    })
      .catch((e) => {
        if (
          start === epoch &&
          e instanceof Problem &&
          [401, 403].includes(e.status)
        )
          clear();
        throw e;
      })
      .finally(() => {
        if (start === epoch) flight = undefined;
      });
  return flight;
}
export async function logout() {
  await locked(async () => {
    await send("auth/logout", { method: "POST" }, false);
    clear(true);
  });
}
export async function request(path: string, opt: Options = {}) {
  const old = token,
    start = epoch;
  try {
    const res = await send(path, opt);
    if (epoch !== start) throw new Problem(401, reasons[401]);
    return res;
  } catch (e) {
    if (!(e instanceof Problem) || e.status !== 401 || epoch !== start) throw e;
    if (old === token) await refresh();
    if (start !== epoch || opt.signal?.aborted) throw e;
    // Only retry an explicit authentication rejection, never an ambiguous write.
    try {
      const res = await send(path, opt);
      if (epoch !== start) throw new Problem(401, reasons[401]);
      return res;
    } catch (error) {
      if (start === epoch && error instanceof Problem && error.status === 401)
        clear();
      throw error;
    }
  }
}
export async function read<T>(path: string, signal?: AbortSignal): Promise<T> {
  return (await request(path, { signal })).json();
}
export async function revision<T>(path: string, opt: Options = {}) {
  const res = await request(path, opt);
  const tag = res.headers.get("ETag");
  if (!tag) throw new Error("Missing revision. Reload before editing.");
  const data: T = await res.json();
  return { data, tag };
}
export async function write<T = void>(
  path: string,
  body?: unknown,
  method = "POST",
  etag?: string,
  key?: string,
): Promise<T> {
  const res = await request(path, { body, method, etag, key });
  const result = res.status === 204 ? undefined : await res.json();
  if (!path.endsWith("/validation")) void client.invalidateQueries();
  return result;
}
export async function download(path: string, name: string) {
  const res = await request(path);
  const reader = res.body?.getReader();
  if (!reader) throw new Error("No download available.");
  const parts: BlobPart[] = [];
  let size = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.length;
    if (size > 64 * 1024 * 1024) {
      await reader.cancel();
      throw new Error("Download exceeds the 64 MiB browser limit.");
    }
    parts.push(new Uint8Array(value));
  }
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob(parts));
  a.download = name.replace(/[^a-zA-Z0-9._-]/g, "_");
  a.click();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
}
export function params(
  path: string,
  values: Record<string, string | undefined>,
) {
  const q = new URLSearchParams();
  for (const [key, val] of Object.entries(values)) if (val) q.set(key, val);
  return path + (q.size ? (path.includes("?") ? "&" : "?") + q : "");
}
// A stream can invalidate during a focus or interval fetch. Preserve the
// highest committed revision for each execution and immutable task identity.
export function newest<T>(previous: T | undefined, incoming: T): T {
  if (
    previous &&
    incoming &&
    typeof previous === "object" &&
    typeof incoming === "object" &&
    "state_version" in previous &&
    "state_version" in incoming &&
    "id" in previous &&
    "id" in incoming &&
    previous.id === incoming.id &&
    typeof previous.state_version === "string" &&
    typeof incoming.state_version === "string" &&
    /^\d+$/.test(previous.state_version) &&
    /^\d+$/.test(incoming.state_version) &&
    BigInt(previous.state_version) > BigInt(incoming.state_version)
  )
    return previous;
  return incoming;
}
export function useData<T>(path: string, ms = 0, done?: (data: T) => boolean) {
  return useQuery({
    queryKey: [path],
    enabled: !!path,
    queryFn: async ({ signal }) => {
      const data = await read<T>(path, signal);
      return path.startsWith("executions/")
        ? newest(client.getQueryData<T>([path]), data)
        : data;
    },
    refetchInterval: (q) => {
      const { data, error } = q.state;
      if (!ms || (data && done?.(data))) return false;
      if (error instanceof Problem) {
        if (error.status >= 400 && error.status < 500 && error.status !== 429)
          return false;
        return Math.max(ms * 4, 15000, error.retry * 1000);
      }
      return ms;
    },
  });
}
export async function collect<T>(path: string, signal?: AbortSignal, max = 10) {
  const items: T[] = [];
  let cursor: string | undefined;
  for (let i = 0; i < max; i++) {
    const page = await read<Page<T>>(
      params(path, { limit: "100", cursor }),
      signal,
    );
    items.push(...page.items);
    if (!page.next_cursor) return items;
    cursor = page.next_cursor;
  }
  throw new Error("Too many results. Narrow your selection.");
}
export function useAll<T>(path: string, ms = 0) {
  return useQuery({
    queryKey: ["collection", path],
    enabled: !!path,
    queryFn: async ({ signal }) => {
      const items = await collect<T>(path, signal);
      if (!/^executions\/[^/]+\/tasks$/.test(path)) return items;
      const prior = client.getQueryData<T[]>(["collection", path]);
      if (!prior?.length) return items;
      const byId = new Map(prior.map((item) => [(item as S["Task"]).id, item]));
      return items.map((item) =>
        newest(byId.get((item as S["Task"]).id), item),
      );
    },
    refetchInterval: (q) => (ms ? (q.state.error ? 30000 : ms) : false),
  });
}
export function useAction() {
  const [error, setError] = useState<Error | null>(null),
    [busy, setBusy] = useState(false),
    guard = useRef(false);
  async function run(fn: () => Promise<unknown>) {
    if (guard.current) return;
    guard.current = true;
    setBusy(true);
    setError(null);
    try {
      await fn();
    } catch (e) {
      setError(e instanceof Error ? e : new Error("Request failed"));
    } finally {
      guard.current = false;
      setBusy(false);
    }
  }
  return { busy, error, run, reset: () => setError(null) };
}
