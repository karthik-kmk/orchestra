import { useEffect, useState } from "react";
import { client, Problem, request, session } from "./api";

const types = new Set([
  "execution.snapshot",
  "execution.refresh_required",
  "workflow.status_changed",
  "task.status_changed",
  "task.retry_scheduled",
]);

export async function parseStream(
  body: ReadableStream<Uint8Array>,
  id: string,
  hint: () => void,
  activity: () => void,
) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) return;
      activity();
      buffer += decoder.decode(value, { stream: true });
      let boundary;
      while ((boundary = /\r?\n\r?\n/.exec(buffer))) {
        const block = buffer.slice(0, boundary.index);
        buffer = buffer.slice(boundary.index + boundary[0].length);
        if (block.length > 8192) throw new Error("Oversize notification");
        const lines = block.split(/\r?\n/);
        const type = lines
          .find((x) => x.startsWith("event:"))
          ?.slice(6)
          .trim();
        if (!type || !types.has(type)) continue;
        let data;
        try {
          data = JSON.parse(
            lines
              .filter((x) => x.startsWith("data:"))
              .map((x) => x.slice(5))
              .join("\n"),
          );
        } catch {
          continue;
        }
        if (data?.execution_id === id) hint();
      }
      if (buffer.length > 8192) throw new Error("Oversize notification");
    }
  } finally {
    await reader.cancel().catch(() => undefined);
  }
}

export function useStream(path: string, enabled: boolean) {
  const [status, set] = useState("Polling");
  useEffect(() => {
    if (!enabled) return;
    let stopped = false,
      controller: AbortController,
      retry: number,
      watch: number,
      pending: number | undefined,
      failures = 0;
    function reconcile() {
      if (stopped || pending !== undefined) return;
      pending = window.setTimeout(() => {
        pending = undefined;
        void client.invalidateQueries(
          {
            predicate: ({ queryKey }) =>
              queryKey.some(
                (k) =>
                  typeof k === "string" &&
                  (k === path ||
                    k.startsWith(path + "/") ||
                    k.startsWith("attempts/")),
              ),
          },
          { cancelRefetch: false },
        );
      }, 400);
    }
    async function connect() {
      if (stopped) return;
      controller = new AbortController();
      function activity() {
        clearTimeout(watch);
        watch = window.setTimeout(() => controller.abort(), 40000);
      }
      activity();
      let pause = 0;
      const started = Date.now();
      try {
        const res = await request(path + "/stream", {
          signal: controller.signal,
          stream: true,
        });
        if (
          !res.body ||
          !res.headers.get("content-type")?.startsWith("text/event-stream")
        )
          throw new Error("Stream unavailable");
        reconcile();
        await parseStream(
          res.body,
          path.split("/")[1],
          () => {
            if (!stopped) set("Live");
            reconcile();
          },
          activity,
        );
      } catch (e) {
        if (e instanceof Problem) {
          if ([401, 403, 404].includes(e.status)) {
            if (!stopped) set("Disconnected");
            return;
          }
          pause = e.retry * 1000;
        }
      } finally {
        clearTimeout(watch);
        controller.abort();
      }
      if (stopped) return;
      if (Date.now() - started > 30000) failures = 0;
      set(navigator.onLine ? "Polling · reconnecting" : "Offline");
      retry = window.setTimeout(
        connect,
        Math.max(
          pause,
          Math.min(30000, 1000 * 2 ** Math.min(failures++, 5)) *
            (0.75 + Math.random() / 4),
        ),
      );
    }
    function stop() {
      stopped = true;
      controller?.abort();
      clearTimeout(retry);
      clearTimeout(watch);
      clearTimeout(pending);
    }
    session.addEventListener("end", stop);
    void connect();
    return () => {
      session.removeEventListener("end", stop);
      stop();
    };
  }, [path, enabled]);
  return status;
}
