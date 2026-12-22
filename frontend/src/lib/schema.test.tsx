import { afterEach, it, expect } from "vitest";
import { render, screen, fireEvent, cleanup } from "@testing-library/react";
import { useState } from "react";
import { Schema } from "../components/Schema";
import { connect, initial, paths, resolve, validation, dict } from "./schema";
import type { Obj } from "./api";
afterEach(cleanup);
const novel = {
  type: "object",
  $defs: {
    config: {
      type: "object",
      properties: {
        name: { type: "string", pattern: "^[A-Z]" },
        mode: { enum: ["A", "B"] },
      },
    },
  },
  required: ["nested"],
  properties: {
    nested: { $ref: "#/$defs/config" },
    limit: { type: "integer", minimum: 0, default: 0 },
    flag: { type: "boolean", default: false },
    list: { type: "array", items: { type: "number" } },
    optional: { anyOf: [{ type: "string" }, { type: "null" }] },
  },
};
function Test() {
  const [v, set] = useState<Obj>(dict(initial(novel)));
  return (
    <>
      <Schema
        schema={novel}
        value={v}
        set={set}
        refs={paths(novel, "tasks.seed.output")}
      />
      <output>{JSON.stringify(v)}</output>
    </>
  );
}
const data = () => JSON.parse(screen.getByRole("status").textContent!);
const input = (key: string, value: string) =>
  fireEvent.change(screen.getByLabelText(key), { target: { value } });
it("renders local definitions and distinct typed values without contract-specific code", () => {
  render(<Test />);
  expect(data()).toEqual({ nested: {}, limit: 0, flag: false });
  input("name", "Alpha");
  input("mode", '"B"');
  expect(data().nested).toEqual({ name: "Alpha", mode: "B" });
  fireEvent.click(screen.getByText("Set null"));
  expect(data().optional).toBe(null);
  fireEvent.click(screen.getByText("Add list item"));
  input("list 1", "7");
  expect(data().list).toEqual([7]);
  fireEvent.click(
    screen.getByText("Null · clear", { selector: "button" }).closest("button")!,
  );
});
it("roundtrips a binding, restores literals and escapes reference-like strings", () => {
  render(<Test />);
  input("limit mapping", "Reference");
  input("limit source", "${tasks.seed.output.limit}");
  expect(data().limit).toBe("${tasks.seed.output.limit}");
  input("limit mapping", "Literal");
  expect(data().limit).toBe(0);
  input("name", "${workflow.inputs.field}");
  expect(data().nested.name).toEqual({ literal: "${workflow.inputs.field}" });
});
it("reports constraints and bounds recursive references", () => {
  expect(validation(novel, { nested: { name: "bad" }, limit: -1 })).toContain(
    "/limit",
  );
  expect(resolve({}, { $ref: "https://example.com" })).toEqual({});
  const loop = { $ref: "#/$defs/self" };
  expect(resolve({ $defs: { self: loop } }, loop)).toEqual({});
});
it("rejects cycles, duplicate edges, missing targets and self links", () => {
  const nodes = connect(
    ["a", "b"].map((id) => ({ id, type: "custom", task_version: "1.0.0" })),
    "a",
    "b",
  );
  for (const [a, b] of [
    ["b", "a"],
    ["a", "a"],
    ["a", "b"],
    ["b", "c"],
  ])
    expect(() => connect(nodes, a, b)).toThrow();
});

it("retains the last valid advanced JSON including unknown properties", () => {
  render(<Test />);
  fireEvent.click(screen.getByText("Edit JSON"));
  const editor = screen.getByRole("textbox");
  fireEvent.change(editor, { target: { value: '{"future":[false,0,null]}' } });
  fireEvent.change(editor, { target: { value: "[" } });
  expect(screen.getByRole("alert").textContent).toContain("last valid");
  expect(data()).toEqual({ future: [false, 0, null] });
});
