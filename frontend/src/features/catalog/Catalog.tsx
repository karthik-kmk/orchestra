import { Link, useParams } from "react-router-dom";
import {
  Title,
  Table,
  Listing,
  State,
  Action,
  Badge,
  time,
  CopyID,
  Code,
} from "../../components/ui";
import { useData, write, type S } from "../../lib/api";
import { useUser } from "../../lib/user";
const guide = (
  <div>
    Deploy a worker with <code>@task</code> functions and configure
    WORKER_MODULES. See the SDK registration guide in README.
  </div>
);
export function Tasks() {
  const id = useParams()["*"],
    d = useData<S["TaskDefinition"]>(id ? "task-definitions/" + id : "");
  return id ? (
    <>
      <Link to="/tasks">← Task Library</Link>
      <Title name={d.data?.name || "Task versions"} sub={d.data?.category} />
      <State q={d} />
      <Listing<S["TaskVersion"]> path={"task-definitions/" + id + "/versions"}>
        {(rows) =>
          rows.map((v) => (
            <section key={v.id}>
              <div className="between">
                <h2>Version {v.version}</h2>
                <Badge value={v.available ? "ONLINE" : "OFFLINE"} />
              </div>
              <p>{v.description}</p>
              <div className="row">
                {v.execution_mode} · {v.available_worker_count} compatible
                online workers
                <Link to={"/workers?capability_version_id=" + v.id}>
                  Workers →
                </Link>
              </div>
              <small>Contract fingerprint</small>
              <CopyID text={v.contract_fingerprint} full />
              <div className="columns">
                <div>
                  <h3>Input schema</h3>
                  <Code value={v.input_schema} />
                </div>
                <div>
                  <h3>Output schema</h3>
                  <Code value={v.output_schema} />
                  <h3>Defaults</h3>
                  <Code value={v.default_settings} />
                </div>
              </div>
            </section>
          ))
        }
      </Listing>
    </>
  ) : (
    <>
      <Title
        name="Task Library"
        sub="Discover versioned contracts registered by worker deployments."
      />
      <Listing<S["TaskDefinition"]>
        path="task-definitions"
        filters={{
          search: "Find task by name",
          category: ["BUILTIN", "CUSTOM"],
          availability: ["true", "false"],
        }}
        empty={guide}
      >
        {(rows) => (
          <Table heads={["Task", "Category", "Latest version", "Registered"]}>
            {rows.map((t) => (
              <tr key={t.id}>
                <td>
                  <Link to={"/tasks/" + t.id}>{t.name}</Link>
                </td>
                <td>
                  <Badge value={t.category} />
                </td>
                <td>{t.latest_version}</td>
                <td>{time(t.created_at)}</td>
              </tr>
            ))}
          </Table>
        )}
      </Listing>
      <details>
        <summary>Register a new task</summary>
        {guide}
      </details>
    </>
  );
}
export function Workers() {
  const id = useParams()["*"],
    u = useUser(),
    path = "workers/" + id,
    q = useData<S["WorkerView"]>(id ? path : "", 10000),
    w = q.data,
    cap = new URLSearchParams(location.search).get("capability_version_id");
  if (!id)
    return (
      <>
        <Title
          name="Workers"
          sub="Inspect sessions, capacity and compatible tasks."
        />
        {cap && <Link to="/workers">Clear capability filter</Link>}
        <Listing<S["WorkerView"]>
          path={
            cap
              ? "workers?capability_version_id=" + encodeURIComponent(cap)
              : "workers"
          }
          poll={10000}
          filters={{
            search: "Search workers",
            status: ["ONLINE", "OFFLINE", "DRAINING", "STARTING"],
          }}
          empty={guide}
        >
          {(rows) => (
            <Table
              heads={[
                "Worker",
                "Status",
                "Active / slots",
                "Last heartbeat",
                "Session",
              ]}
            >
              {rows.map((v) => (
                <tr key={v.id}>
                  <td>
                    <Link to={"/workers/" + v.id}>{v.name}</Link>
                  </td>
                  <td>
                    <Badge value={v.status} />
                  </td>
                  <td>
                    {v.active_tasks} / {v.concurrency_limit}
                  </td>
                  <td>{time(v.last_heartbeat_at)}</td>
                  <td>{v.session_id ? <CopyID text={v.session_id} /> : "—"}</td>
                </tr>
              ))}
            </Table>
          )}
        </Listing>
      </>
    );
  return (
    <>
      <Link to="/workers">← Workers</Link>
      <State q={q} />
      {w && (
        <>
          <Title name={w.name} sub={<Badge value={w.status} />}>
            {u.drain && w.status === "ONLINE" && (
              <Action
                className="danger"
                confirm={
                  "Drain " +
                  w.name +
                  "? Existing work may finish. No new claims will be accepted."
                }
                action={() => write(path + "/drain", {})}
              >
                Drain worker
              </Action>
            )}
          </Title>
          <section className="stack">
            <div>
              Active tasks {w.active_tasks} / {w.concurrency_limit}
            </div>
            <div>
              Heartbeat {time(w.last_heartbeat_at)} · Expires{" "}
              {time(w.heartbeat_expires_at)}
            </div>
            {w.session_id && (
              <div>
                Session <CopyID text={w.session_id} full />
              </div>
            )}
          </section>
          <h2>Capabilities</h2>
          <Listing<S["CapabilityView"]> path={path + "/capabilities"}>
            {(rows) => (
              <Table heads={["Task", "Version", "Routing group", "Registered"]}>
                {rows.map((v) => (
                  <tr key={v.task_version_id}>
                    <td>{v.task_name}</td>
                    <td>{v.task_version}</td>
                    <td>
                      <code>{v.routing_group}</code>
                    </td>
                    <td>{time(v.registered_at)}</td>
                  </tr>
                ))}
              </Table>
            )}
          </Listing>
        </>
      )}
    </>
  );
}
