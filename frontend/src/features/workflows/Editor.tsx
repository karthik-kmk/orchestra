import { useState, useEffect } from "react";
import { useBlocker } from "react-router-dom";
import {
  Search,
  Box,
  CheckCheck,
  Save,
  Upload,
  PanelLeft,
  PanelRight,
  Network,
} from "lucide-react";
import { Graph, arrange } from "../../components/Graph";
import { Code, ErrorBox, State, Badge } from "../../components/ui";
import {
  useAction,
  revision,
  write,
  Problem,
  client,
  type Obj,
  type S,
} from "../../lib/api";
import { contract, useCatalog } from "../../lib/registry";
import { connect, initial, dict, object, reference } from "../../lib/schema";
import { Inspector, Parameters } from "./Inspector";
type Doc = { definition: S["Graph"]; editor_layout: Obj };
type Base = { doc: Doc; tag: string; rev: string };
export function draft(data: S["DraftView"], tag: string): Base {
  const g = data.definition;
  if (!Array.isArray(g.tasks) || typeof g.name !== "string")
    throw Error("Invalid draft structure");
  return {
    doc: { definition: g as S["Graph"], editor_layout: data.editor_layout },
    tag,
    rev: data.revision,
  };
}
function rewrite(value: unknown, old: string, next: string): unknown {
  if (
    typeof value === "string" &&
    reference(value) &&
    value.startsWith("${tasks." + old + ".output")
  )
    return value.replace(
      "tasks." + old + ".output",
      "tasks." + next + ".output",
    );
  if (Array.isArray(value)) return value.map((x) => rewrite(x, old, next));
  if (object(value) && !(Object.keys(value).length === 1 && "literal" in value))
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [k, rewrite(v, old, next)]),
    );
  return value;
}
export function Editor({ base, path }: { base: Base; path: string }) {
  const [saved, save] = useState(base),
    [doc, set] = useState(base.doc),
    [search, filter] = useState(""),
    [selected, pick] = useState(""),
    [left, library] = useState(true),
    [right, inspect] = useState(true);
  const [result, report] = useState<S["Result"]>(),
    [message, note] = useState(""),
    [remote, compare] = useState<Base>(),
    a = useAction(),
    catalog = useCatalog();
  const versions = catalog.data || [],
    g = doc.definition,
    tasks = g.tasks,
    layout = doc.editor_layout,
    n = tasks.find((t) => t.id === selected);
  const dirty = doc !== saved.doc;
  const blocker = useBlocker(dirty);
  useEffect(() => {
    if (blocker.state === "blocked") {
      if (confirm("Discard unsaved draft changes?")) blocker.proceed();
      else blocker.reset();
    }
  }, [blocker]);
  useEffect(() => {
    function warn(e: BeforeUnloadEvent) {
      if (dirty) e.preventDefault();
    }
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);
  function change(definition: S["Graph"], editor_layout = layout) {
    if (a.busy) return;
    set({ definition, editor_layout });
    report(undefined);
    note("");
  }
  function select(id: string) {
    pick(id);
    inspect(true);
  }
  function add(id: string, x?: number, y?: number) {
    const v = versions.find((t) => t.id === id);
    if (!v) return;
    const stem = v.name
      .split(".")
      .at(-1)!
      .replace(/[^\w-]/g, "_");
    let key = stem,
      i = 2;
    while (tasks.some((t) => t.id === key)) key = stem + "_" + i++;
    const step = {
      id: key,
      type: v.name,
      task_version: v.version,
      inputs: dict(initial(v.input_schema)),
      depends_on: [],
    };
    change(
      { ...g, tasks: [...tasks, step] },
      {
        ...layout,
        [key]: {
          x: x ?? (tasks.length % 2) * 276,
          y: y ?? Math.floor(tasks.length / 2) * 150,
        },
      },
    );
    select(key);
  }
  function link(source: string, target: string) {
    try {
      change({ ...g, tasks: connect(tasks, source, target) });
      select(target);
    } catch (e) {
      note(String(e));
    }
  }
  function replace(next?: string) {
    if (!n) return;
    if (
      next !== undefined &&
      (!/^[\w-]{1,150}$/.test(next) || tasks.some((t) => t.id === next))
    ) {
      note("Use a unique ID with letters, numbers, underscores or hyphens.");
      return;
    }
    if (
      !next &&
      !confirm(
        "Delete " +
          selected +
          " and its connections? References will require validation.",
      )
    )
      return;
    const updated = tasks
      .filter((t) => next || t.id !== selected)
      .map((t) => ({
        ...t,
        id: t.id === selected ? next! : t.id,
        depends_on: (t.depends_on || []).flatMap((k) =>
          k === selected ? (next ? [next] : []) : [k],
        ),
        inputs: next ? dict(rewrite(t.inputs, selected, next)) : t.inputs,
        condition:
          t.condition && next
            ? dict(rewrite(t.condition, selected, next))
            : t.condition,
      }));
    const edges = g.edges
      ?.filter((e) => next || (e.from !== selected && e.to !== selected))
      .map((e) => ({
        ...e,
        from: e.from === selected ? next! : e.from,
        to: e.to === selected ? next! : e.to,
        condition: next
          ? dict(rewrite(e.condition, selected, next))
          : e.condition,
      }));
    const pos = { ...layout };
    if (next && pos[selected]) pos[next] = pos[selected];
    delete pos[selected];
    change({ ...g, tasks: updated, edges }, pos);
    select(next || "");
    if (!next)
      note("Task removed. Validate remaining references before publishing.");
  }
  function load(b: Base) {
    save(b);
    set(b.doc);
    compare(undefined);
    report(undefined);
    a.reset();
  }
  async function perform(mode: string) {
    if (document.querySelector(".editor [aria-invalid=true]"))
      throw Error("Fix invalid JSON before continuing.");
    if (mode === "validate") {
      report(await write<S["Result"]>(path + "/validation", { definition: g }));
      return;
    }
    if (mode === "publish") {
      if (
        dirty ||
        !confirm(
          "Publish this saved revision as an immutable workflow version?",
        )
      )
        return;
      const v = await write<S["VersionView"]>(
        path + "/versions",
        {},
        "POST",
        saved.tag,
      );
      const fresh = await revision<S["DraftView"]>(path + "/draft");
      load(draft(fresh.data, fresh.tag));
      note("Published version " + v.version);
      return;
    }
    const r = await revision<S["DraftView"]>(path + "/draft", {
      method: "PUT",
      body: doc,
      etag: saved.tag,
    });
    load(draft(r.data, r.tag));
    note("Draft saved");
    void client.invalidateQueries();
  }
  const issues = [...(result?.errors || []), ...(result?.warnings || [])];
  const status = Object.fromEntries(
    tasks.map((t, i) => [
      t.id,
      result?.errors?.some((e) => e.path.startsWith("tasks[" + i + "]"))
        ? "INVALID"
        : !contract(t, versions)?.available
          ? "OFFLINE"
          : result?.valid
            ? "VALID"
            : "DRAFT",
    ]),
  );
  return (
    <div className="editor stack">
      <div className="between">
        <div className="row">
          <Badge value="DRAFT" />
          <span className="muted">
            Revision {saved.rev} · {dirty ? "Unsaved changes" : "Saved"}
          </span>
        </div>
        <div className="row">
          <button
            disabled={a.busy}
            onClick={() => a.run(() => perform("validate"))}
          >
            <CheckCheck />
            Validate
          </button>
          <button
            disabled={!dirty || a.busy}
            onClick={() => a.run(() => perform("save"))}
          >
            <Save />
            Save draft
          </button>
          <button
            className="primary"
            disabled={dirty || a.busy || !tasks.length}
            onClick={() => a.run(() => perform("publish"))}
          >
            <Upload />
            Publish
          </button>
        </div>
      </div>
      <ErrorBox error={a.error} />
      {a.error instanceof Problem && [412, 428].includes(a.error.status) && (
        <button
          onClick={() =>
            a.run(async () => {
              const r = await revision<S["DraftView"]>(path + "/draft");
              compare(draft(r.data, r.tag));
            })
          }
        >
          Compare server draft
        </button>
      )}
      {remote && (
        <section>
          <h3>Server revision {remote.rev}</h3>
          <div className="columns">
            <Code value={remote.doc} />
            <Code value={doc} />
          </div>
          <button
            onClick={() => {
              if (confirm("Discard local edits?")) load(remote);
            }}
          >
            Reload server draft
          </button>
          <button
            onClick={() => {
              if (
                confirm(
                  "Keep your local copy for review against the new revision? Saving will replace the server draft.",
                )
              ) {
                save(remote);
                compare(undefined);
              }
            }}
          >
            Reapply local changes
          </button>
        </section>
      )}
      {message && <div role="status">{message}</div>}
      {result && (
        <div className="row">
          <Badge value={result.valid ? "VALID" : "INVALID"} />
          {issues.map((e, i) => (
            <button
              key={i}
              onClick={() => {
                const index = Number(e.path.match(/\[(\d+)\]/)?.[1]);
                select(
                  e.path.startsWith("edges")
                    ? g.edges?.[index]?.to || ""
                    : tasks[index]?.id || "",
                );
              }}
            >
              {e.path} · {e.code} · {e.message}
            </button>
          ))}
        </div>
      )}
      <div className="row">
        <button aria-pressed={left} onClick={() => library(!left)}>
          <PanelLeft />
          Library
        </button>
        <button onClick={() => change(g, arrange(tasks))}>
          <Network />
          Auto layout
        </button>
        <select
          aria-label="Inspect task"
          value={selected}
          onChange={(e) => select(e.target.value)}
        >
          <option value="">Workflow parameters</option>
          {tasks.map((t) => (
            <option key={t.id}>{t.id}</option>
          ))}
        </select>
        <button aria-pressed={right} onClick={() => inspect(!right)}>
          <PanelRight />
          Inspector
        </button>
      </div>
      <div className="studio">
        {left && (
          <div className="palette">
            <h3>Task library</h3>
            <label className="search">
              <Search />
              <input
                type="search"
                aria-label="Find task"
                placeholder="Find a task"
                value={search}
                onChange={(e) => filter(e.target.value)}
              />
            </label>
            <State q={catalog} />
            {["CUSTOM", "BUILTIN"].map((cat) => (
              <div key={cat}>
                <small>{cat}</small>
                {versions
                  .filter(
                    (v) =>
                      v.category === cat &&
                      v.name.toLowerCase().includes(search.toLowerCase()),
                  )
                  .map((v) => (
                    <button
                      key={v.id}
                      draggable
                      onDragStart={(e) => e.dataTransfer.setData("task", v.id)}
                      onClick={() => add(v.id)}
                    >
                      <Box />
                      <span>
                        {v.name}
                        <small>
                          v{v.version} ·{" "}
                          {v.available
                            ? v.available_worker_count + " online"
                            : "Offline"}
                        </small>
                      </span>
                    </button>
                  ))}
              </div>
            ))}
          </div>
        )}
        <Graph
          graph={g}
          layout={layout}
          move={(v) => change(g, v)}
          select={select}
          selected={selected}
          link={link}
          drop={add}
          status={status}
        />
        {right && (
          <div className="inspector" key={selected}>
            {n ? (
              <Inspector
                node={n}
                graph={g}
                versions={versions}
                change={change}
                remove={() => replace()}
                rename={replace}
                link={(id) => link(id, n.id)}
              />
            ) : (
              <Parameters
                schema={g.parameters_schema || {}}
                set={(parameters_schema) => change({ ...g, parameters_schema })}
              />
            )}
          </div>
        )}
      </div>
    </div>
  );
}
