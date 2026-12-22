import Ajv from "ajv/dist/2020";
import formats from "ajv-formats";
import type { Obj, S } from "./api";
export const object = (v: unknown): v is Obj =>
  !!v && typeof v === "object" && !Array.isArray(v);
export const dict = (v: unknown) => (object(v) ? v : {});
export function resolve(root: Obj, s: Obj, depth = 0): Obj {
  if (depth > 12) return {};
  if (typeof s.$ref === "string") {
    if (!s.$ref.startsWith("#/$defs/")) return {};
    const key = s.$ref.slice(8),
      defs = dict(root.$defs);
    return Object.hasOwn(defs, key)
      ? resolve(root, dict(defs[key]), depth + 1)
      : {};
  }
  if (Array.isArray(s.anyOf)) {
    const parts = s.anyOf.filter((x) => x.type !== "null");
    if (parts.length === 1)
      return {
        ...resolve(root, dict(parts[0]), depth + 1),
        nullable: parts.length !== s.anyOf.length,
      };
  }
  if (Array.isArray(s.type) && s.type.length === 2 && s.type.includes("null"))
    return { ...s, type: s.type.find((t) => t !== "null"), nullable: true };
  return s;
}
export function initial(root: Obj, source = root, depth = 0): unknown {
  if (depth > 10) return undefined;
  if (Object.hasOwn(source, "default")) return source.default;
  const s = resolve(root, source);
  if (s.type === "object") {
    const values: Obj = {};
    for (const [k, v] of Object.entries(dict(s.properties))) {
      const f = dict(v);
      if (
        Object.hasOwn(f, "default") ||
        (Array.isArray(s.required) &&
          s.required.includes(k) &&
          ["array", "object"].includes(String(resolve(root, f).type)))
      )
        Object.defineProperty(values, k, {
          enumerable: true,
          value: initial(root, f, depth + 1),
        });
    }
    return values;
  }
  if (s.type === "array") return [];
  return undefined;
}
export const reference = (v: unknown) =>
  typeof v === "string" &&
  /^\$\{(?:tasks\.[\w-]+\.output|workflow\.inputs)(?:\.[\w-]+)*\}$/.test(v);
export function validation(schema: Obj, value: unknown) {
  try {
    const check = formats(
      new Ajv({
        strict: false,
        allErrors: true,
        validateFormats: true,
        ownProperties: true,
      }),
    ).compile(schema);
    if (!check(value))
      return check.errors
        ?.slice(0, 6)
        .map((e) => (e.instancePath || "/") + " " + e.message)
        .join(" · ");
  } catch {
    return "Advanced schema · validation deferred to server";
  }
}
export type Ref = { path: string; type: string };
export function paths(root: Obj, prefix: string, whole = true) {
  const refs: Ref[] = [];
  function walk(schema: Obj, name: string, n: number) {
    if (n > 8 || refs.length >= 300) return;
    const s = resolve(root, schema);
    if (n || whole)
      refs.push({ path: "${" + name + "}", type: String(s.type || "unknown") });
    for (const [key, v] of Object.entries(dict(s.properties)))
      walk(dict(v), name + "." + key, n + 1);
  }
  walk(root, prefix, 0);
  return refs;
}
export function ancestors(nodes: S["Node"][], id: string) {
  const found = new Set<string>(),
    queue = [id];
  while (queue.length) {
    const k = queue.pop();
    for (const parent of nodes.find((n) => n.id === k)?.depends_on || [])
      if (!found.has(parent)) {
        found.add(parent);
        queue.push(parent);
      }
  }
  return found;
}
export function connect(nodes: S["Node"][], source: string, target: string) {
  if (
    !nodes.some((n) => n.id === source) ||
    !nodes.some((n) => n.id === target) ||
    source === target ||
    ancestors(nodes, source).has(target) ||
    nodes.find((n) => n.id === target)?.depends_on?.includes(source)
  )
    throw new Error(
      "Connection would duplicate a dependency or create a cycle.",
    );
  return nodes.map((n) =>
    n.id === target
      ? { ...n, depends_on: [...(n.depends_on || []), source] }
      : n,
  );
}
