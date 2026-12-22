import { useState } from "react";
import {
  Link,
  useParams,
  useNavigate,
  useSearchParams,
} from "react-router-dom";
import { Plus, Play, Download, FileUp, Workflow } from "lucide-react";
import { useQuery } from "@tanstack/react-query";
import {
  Action,
  Code,
  Form,
  Listing,
  Modal,
  State,
  Table,
  Title,
  field,
  time,
  Badge,
  CopyID,
} from "../../components/ui";
import { useUser } from "../../lib/user";
import {
  useData,
  useAll,
  write,
  revision,
  download,
  type S,
  type Obj,
} from "../../lib/api";
import { dict, initial } from "../../lib/schema";
import { Schema } from "../../components/Schema";
import { Editor, draft } from "./Editor";
import { Graph } from "../../components/Graph";
type Flow = S["WorkflowView"];
export function Workflows() {
  const u = useUser(),
    nav = useNavigate(),
    [search, set] = useSearchParams(),
    modal = search.get("new");
  return (
    <>
      <Title name="Workflows" sub="Compose tasks into versioned graphs.">
        {u.edit && (
          <>
            <button onClick={() => set({ new: "import" })}>
              <FileUp />
              Import
            </button>
            <button className="primary" onClick={() => set({ new: "create" })}>
              <Plus />
              New workflow
            </button>
          </>
        )}
      </Title>
      {u.edit && modal && (
        <Modal
          title={modal === "import" ? "Import workflow" : "New workflow"}
          close={() => set({})}
        >
          <Form
            label="Create draft"
            submit={async (f) => {
              const name = field(f, "name").trim();
              let result: Flow;
              if (modal === "import") {
                const file = f.get("file");
                if (!(file instanceof File) || file.size > 524288)
                  throw Error("Select a file up to 512 KiB.");
                result = await write("workflows/import", {
                  name: name || undefined,
                  content: await file.text(),
                  format: /\.json$/i.test(file.name) ? "json" : "yaml",
                });
              } else
                result = await write("workflows", {
                  name,
                  description: field(f, "description"),
                });
              nav("/workflows/" + result.id, { replace: true });
            }}
          >
            <label>
              Workflow name
              <input
                name="name"
                maxLength={200}
                required={modal !== "import"}
              />
            </label>
            {modal === "import" ? (
              <label>
                JSON or YAML
                <input
                  type="file"
                  name="file"
                  required
                  accept=".json,.yaml,.yml"
                />
              </label>
            ) : (
              <label>
                Description
                <textarea name="description" />
              </label>
            )}
          </Form>
        </Modal>
      )}
      <Listing<Flow>
        path="workflows"
        filters={{ search: "Search workflows", archived: ["false", "true"] }}
        empty="No workflows here yet. Create or import a draft to get started."
      >
        {(rows) => (
          <Table heads={["Workflow", "Version", "State", "Last updated"]}>
            {rows.map((w) => (
              <tr key={w.id}>
                <td>
                  <Link to={"/workflows/" + w.id}>
                    <Workflow />
                    {w.name}
                  </Link>
                  <small>{w.description}</small>
                </td>
                <td>{w.latest_version ? "v" + w.latest_version : "—"}</td>
                <td>
                  <Badge
                    value={
                      w.archived_at
                        ? "ARCHIVED"
                        : w.latest_version
                          ? "PUBLISHED"
                          : "DRAFT"
                    }
                  />
                </td>
                <td>{time(w.updated_at)}</td>
              </tr>
            ))}
          </Table>
        )}
      </Listing>
    </>
  );
}
export function RunDialog({
  version,
  close,
  run,
}: {
  version: S["VersionView"];
  close: () => void;
  run?: S["Execution"];
}) {
  const nav = useNavigate(),
    schema = version.definition.parameters_schema || {};
  const [inputs, edit] = useState<Obj>(run?.inputs || dict(initial(schema))),
    [key] = useState(() => crypto.randomUUID());
  return (
    <Modal
      title={(run ? "Rerun " : "Run ") + version.definition.name}
      close={close}
    >
      <Form
        label={run ? "Submit rerun" : "Start execution"}
        submit={async () => {
          const ack = await write<S["Accepted"]>(
            run ? "executions/" + run.id + "/rerun" : "executions",
            run ? { inputs } : { workflow_version_id: version.id, inputs },
            "POST",
            undefined,
            key,
          );
          nav("/executions/" + ack.id);
        }}
      >
        <div>
          Published version {version.version} <CopyID text={version.id} />
        </div>
        <Schema schema={schema} value={inputs} set={edit} />
      </Form>
    </Modal>
  );
}
export function WorkflowPage() {
  const { id, version } = useParams(),
    path = "workflows/" + id,
    nav = useNavigate(),
    u = useUser();
  const [modal, show] = useState(""),
    [selected, pick] = useState("");
  const flow = useData<Flow>(path),
    versions = useAll<S["Summary"]>(path + "/versions");
  const pinned = useData<S["VersionView"]>(
    version ? path + "/versions/" + version : "",
  );
  const draftQ = useQuery({
    queryKey: [path + "/draft"],
    enabled: !version,
    queryFn: async ({ signal }) => {
      const r = await revision<S["DraftView"]>(path + "/draft", { signal });
      return draft(r.data, r.tag);
    },
  });
  const w = flow.data,
    doc = version ? pinned.data : draftQ.data?.doc,
    can = u.edit && !w?.archived_at;
  if (!w) return <State q={flow} />;
  return (
    <>
      <Title
        name={w.name}
        sub={
          w.archived_at
            ? "Archived"
            : version
              ? "Published · immutable version " + version
              : w.description || "Workflow draft"
        }
      >
        <select
          aria-label="Workflow version"
          value={version || ""}
          onChange={(e) =>
            nav(
              "/" +
                path +
                (e.target.value ? "/versions/" + e.target.value : ""),
            )
          }
        >
          <option value="">Draft</option>
          {versions.data?.map((v) => (
            <option key={v.id} value={v.version}>
              Version {v.version}
            </option>
          ))}
        </select>
        <button onClick={() => show("Manage workflow")}>Manage</button>
        {version && !w.archived_at && (
          <button
            className="primary"
            disabled={!pinned.data}
            onClick={() => show("Run")}
          >
            <Play />
            Run
          </button>
        )}
      </Title>
      <State q={versions} />
      <State q={version ? pinned : draftQ} />
      {modal === "Run" && pinned.data && (
        <RunDialog version={pinned.data} close={() => show("")} />
      )}
      {modal === "Manage workflow" && (
        <Modal title={modal} close={() => show("")}>
          <div className="stack">
            <div className="row">
              {["json", "yaml"].map((f) => (
                <Action
                  key={f}
                  action={() =>
                    download(
                      path +
                        "/export?format=" +
                        f +
                        (version ? "&version=" + version : ""),
                      w.name + "." + f,
                    )
                  }
                >
                  <Download />
                  Export {f.toUpperCase()}
                </Action>
              ))}
            </div>
            {can && (
              <Form
                label="Update metadata"
                submit={async (f) => {
                  await write(
                    path,
                    {
                      name: field(f, "name"),
                      description: field(f, "description"),
                    },
                    "PATCH",
                  );
                  show("");
                }}
              >
                <label>
                  Name
                  <input name="name" required defaultValue={w.name} />
                </label>
                <label>
                  Description
                  <textarea name="description" defaultValue={w.description} />
                </label>
              </Form>
            )}
            {u.edit && (
              <Form
                label="Clone workflow"
                submit={async (f) => {
                  const v = await write<Flow>(path + "/clone", {
                    name: field(f, "name"),
                    version: version ? Number(version) : undefined,
                  });
                  nav("/workflows/" + v.id);
                }}
              >
                <label>
                  Clone {version ? "version " + version : "draft"} as
                  <input name="name" required defaultValue={w.name + " copy"} />
                </label>
              </Form>
            )}
            {can && (
              <Action
                className="danger"
                confirm={"Archive " + w.name + "? New runs will be disabled."}
                action={async () => {
                  await write(path + "/archive", {});
                  show("");
                }}
              >
                Archive workflow
              </Action>
            )}
          </div>
        </Modal>
      )}
      {!version && can && draftQ.data ? (
        <Editor base={draftQ.data} path={path} />
      ) : (
        doc && (
          <section>
            <div className="between">
              <Badge value={version ? "PUBLISHED" : "READ ONLY"} />
              <select
                aria-label="View task"
                value={selected}
                onChange={(e) => pick(e.target.value)}
              >
                <option value="">Select a task</option>
                {doc.definition.tasks.map((t) => (
                  <option key={t.id}>{t.id}</option>
                ))}
              </select>
            </div>
            <Graph
              graph={doc.definition}
              layout={doc.editor_layout}
              select={pick}
              selected={selected}
            />
            {selected && (
              <Code
                value={doc.definition.tasks.find((n) => n.id === selected)}
              />
            )}
            <details>
              <summary>Definition & metadata</summary>
              <Code value={doc} />
            </details>
          </section>
        )
      )}
      <details>
        <summary>Version history</summary>
        {versions.data?.map((v) => (
          <Link
            key={v.id}
            className="rule between"
            to={"/" + path + "/versions/" + v.version}
          >
            Version {v.version} · {time(v.published_at)} · {v.id}
          </Link>
        ))}
      </details>
    </>
  );
}
