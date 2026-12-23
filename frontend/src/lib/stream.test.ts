import { newest } from "./api";
import { expect, it, vi } from "vitest";
import { parseStream } from "./stream";

function chunks(text: string) {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const byte of new TextEncoder().encode(text))
        controller.enqueue(Uint8Array.of(byte));
      controller.close();
    },
  });
}
it("accepts split UTF-8, multiline hints and ignores unrelated frames", async () => {
  const hint = vi.fn();
  const body = chunks(
    ': keepalive\n\nevent: unknown\ndata: {"execution_id":"é"}\n\nevent: execution.snapshot\ndata: {\n\nevent: execution.snapshot\r\ndata: {"execution_id":\r\ndata: "é"}\r\n\r\nevent: task.status_changed\ndata: {"execution_id":"other"}\n\n',
  );
  await parseStream(body, "é", hint, vi.fn());
  expect(hint).toHaveBeenCalledTimes(1);
});
it("bounds incomplete notifications", async () => {
  await expect(
    parseStream(chunks("x".repeat(8193)), "x", vi.fn(), vi.fn()),
  ).rejects.toThrow("Oversize");
});
it("ignores late snapshots beyond JS integer precision", () => {
  const latest = { id: "task", state_version: "9007199254740993" };
  const late = { ...latest, state_version: "9007199254740992" };
  expect(newest(latest, late)).toBe(latest);
  expect(newest(late, latest)).toBe(latest);
});
