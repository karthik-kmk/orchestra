import { useState } from "react";
import { Json, Schema } from "../../components/Schema";
import { Choices, Code } from "../../components/ui";
import { ancestors, object, dict, paths, type Ref } from "../../lib/schema";
import { contract } from "../../lib/registry";
import type { S, Obj } from "../../lib/api";
function Condition({
  value,
  refs,
  set,
}: {
  value?: Obj | null;
  refs: Ref[];
  set: (v?: Obj) => void;
}) {
  const [raw, toggle] = useState(false);
  if (!value)
    return (
      <button
        type="button"
        onClick={() =>
          set({ op: "eq", args: [{ literal: true }, { literal: true }] })
        }
      >
        Add condition
      </button>
    );
  const args = Array.isArray(value.args) ? value.args : [];
  return (
    <div className="stack field">
      <div className="between">
        Condition<button onClick={() => toggle(!raw)}>AST</button>
        <button onClick={() => set()}>Remove</button>
      </div>
      {raw ||
      !args.length ||
      args.some((x) => !object(x) || !("literal" in x || "ref" in x)) ? (
        <Json
          label="Condition JSON"
          objectOnly
          value={value}
          set={(v) => set(dict(v))}
        />
      ) : (
        <>
          <select
            aria-label="Operator"
            value={String(value.op)}
            onChange={(e) =>
              set({
                op: e.target.value,
                args:
                  e.target.value === "not"
                    ? [args[0]]
                    : [args[0], args[1] ?? { literal: true }],
              })
            }
          >
            <Choices
              items={["eq", "ne", "lt", "lte", "gt", "gte", "and", "or", "not"]}
            />
          </select>
          {args.map((x, i) => {
            function replace(v: Obj) {
              set({ ...value, args: args.map((a, j) => (j === i ? v : a)) });
            }
            return (
              <div key={i}>
                <select
                  aria-label={"Operand " + (i + 1)}
                  value={x.ref ?? ""}
                  onChange={(e) =>
                    replace(
                      e.target.value
                        ? { ref: e.target.value }
                        : { literal: true },
                    )
                  }
                >
                  <option value="">Typed literal</option>
                  {refs.map((r) => (
                    <option key={r.path}>{r.path}</option>
                  ))}
                </select>
                {!x.ref && (
                  <Json
                    label="Value"
                    value={x.literal}
                    set={(v) => replace({ literal: v })}
                  />
                )}
              </div>
            );
          })}
        </>
      )}
    </div>
  );
}
export function Parameters({
  schema,
  set,
}: {
  schema: Obj;
  set: (v: Obj) => void;
}) {
  const [field, name] = useState(""),
    [type, choose] = useState("string");
  return (
    <div className="stack">
      <h3>Workflow parameters</h3>
      <input
        aria-label="Parameter name"
        placeholder="Field name"
        value={field}
        onChange={(e) => name(e.target.value)}
      />
      <select
        aria-label="Parameter type"
        value={type}
        onChange={(e) => choose(e.target.value)}
      >
        <Choices
          items={["string", "number", "integer", "boolean", "array", "object"]}
        />
      </select>
      <button
        disabled={
          !/^[\w-]+$/.test(field) ||
          Object.hasOwn(dict(schema.properties), field)
        }
        onClick={() => {
          set({
            ...schema,
            type: "object",
            properties: { ...dict(schema.properties), [field]: { type } },
          });
          name("");
        }}
      >
        Add parameter
      </button>
      <Json
        label="Parameters schema"
        objectOnly
        value={schema}
        set={(v) => set(dict(v))}
      />
    </div>
  );
}
export function Inspector({
  node: n,
  graph: g,
  versions,
  change,
  rename,
  remove,
  link,
}: {
  node: S["Node"];
  graph: S["Graph"];
  versions: S["TaskVersion"][];
  change: (g: S["Graph"]) => void;
  rename: (v: string) => void;
  remove: () => void;
  link: (id: string) => void;
}) {
  const [name, edit] = useState(n.id),
    c = contract(n, versions),
    deps = n.depends_on || [],
    edges = g.edges || [];
  const refs = paths(g.parameters_schema || {}, "workflow.inputs", false);
  for (const id of ancestors(g.tasks, n.id)) {
    const step = g.tasks.find((t) => t.id === id);
    if (step)
      refs.push(
        ...paths(
          contract(step, versions)?.output_schema || {},
          "tasks." + id + ".output",
        ),
      );
  }
  function patch(v: Partial<S["Node"]>, newEdges = edges) {
    change({
      ...g,
      tasks: g.tasks.map((t) => (t.id === n.id ? { ...t, ...v } : t)),
      edges: newEdges,
    });
  }
  const retry: S["Retry"] = {
    max_attempts: 3,
    initial_delay_seconds: 5,
    max_delay_seconds: 60,
    jitter: true,
    backoff: "exponential",
    ...dict(c?.default_settings.retry),
    ...n.retry,
  };
  return (
    <div className="stack">
      <h3>Task settings</h3>
      <label>
        Node ID
        <input value={name} onChange={(e) => edit(e.target.value)} />
      </label>
      {name !== n.id && (
        <button onClick={() => rename(name)}>Apply rename</button>
      )}
      <strong>{n.type}</strong>
      <label>
        Registered version
        <select
          value={n.task_version}
          onChange={(e) => {
            if (
              confirm(
                "Keep current inputs and switch contract? Validate for incompatible changes.",
              )
            )
              patch({ task_version: e.target.value });
          }}
        >
          <Choices
            items={[
              ...new Set([
                n.task_version,
                ...versions
                  .filter((v) => v.name === n.type)
                  .map((v) => v.version),
              ]),
            ]}
          />
        </select>
      </label>
      {!c?.available && (
        <small className="warn">No online worker for this version</small>
      )}
      <label>
        Dependencies
        <select value="" onChange={(e) => link(e.target.value)}>
          <option value="">Add upstream task</option>
          <Choices
            items={g.tasks
              .map((t) => t.id)
              .filter((id) => id !== n.id && !deps.includes(id))}
          />
        </select>
      </label>
      {deps.map((id) => {
        const rest = edges.filter((e) => e.from !== id || e.to !== n.id);
        return (
          <div key={id} className="field">
            <div className="between">
              {id}
              <button
                onClick={() => {
                  if (
                    confirm(
                      "Disconnect " +
                        id +
                        "? Check references before publishing.",
                    )
                  )
                    patch({ depends_on: deps.filter((k) => k !== id) }, rest);
                }}
              >
                Disconnect
              </button>
            </div>
            <Condition
              refs={refs}
              value={
                edges.find((e) => e.from === id && e.to === n.id)?.condition
              }
              set={(v) =>
                patch(
                  {},
                  v ? [...rest, { from: id, to: n.id, condition: v }] : rest,
                )
              }
            />
          </div>
        );
      })}
      <Schema
        schema={c?.input_schema || {}}
        value={n.inputs || {}}
        set={(inputs) => patch({ inputs })}
        refs={refs}
      />
      <details>
        <summary>Node condition</summary>
        <Condition
          refs={refs}
          value={n.condition}
          set={(condition) => patch({ condition })}
        />
      </details>
      <details>
        <summary>Execution & retries</summary>
        {(["priority", "timeout_seconds"] as const).map((k) => (
          <label key={k}>
            {k.replaceAll("_", " ")}
            <input
              type="number"
              value={
                n[k] ??
                Number(c?.default_settings[k] ?? (k === "priority" ? 0 : 60))
              }
              onChange={(e) => patch({ [k]: Number(e.target.value) })}
            />
          </label>
        ))}
        {(
          [
            "max_attempts",
            "initial_delay_seconds",
            "max_delay_seconds",
          ] as const
        ).map((k) => (
          <label key={k}>
            {k.replaceAll("_", " ")}
            <input
              type="number"
              value={retry[k]}
              onChange={(e) =>
                patch({ retry: { ...retry, [k]: Number(e.target.value) } })
              }
            />
          </label>
        ))}
        <label className="row">
          <input
            type="checkbox"
            checked={retry.jitter}
            onChange={(e) =>
              patch({ retry: { ...retry, jitter: e.target.checked } })
            }
          />
          Exponential backoff with jitter
        </label>
      </details>
      <details>
        <summary>Output schema</summary>
        <Code value={c?.output_schema} />
      </details>
      <button className="danger" onClick={remove}>
        Delete task
      </button>
    </div>
  );
}
