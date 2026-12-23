import { useStream } from "../../lib/stream";
import { useState, useEffect, useRef } from "react";
import { Link, useParams } from "react-router-dom";
import { RotateCcw, Square, Download } from "lucide-react";
import {
  Action,
  Form,
  Modal,
  Title,
  State,
  Table,
  Listing,
  Sync,
  Code,
  CopyID,
  Badge,
  time,
  field,
  Choices,
  Empty,
} from "../../components/ui";
import {
  client,
  useAll,
  useData,
  write,
  download,
  params,
  type S,
  type Page,
} from "../../lib/api";
import { object } from "../../lib/schema";
import { usePinned } from "../../lib/registry";
import { RunDialog } from "../workflows/Workflows";
import { Graph } from "../../components/Graph";
const terminal = (e: S["Execution"]) =>
  ["SUCCEEDED", "FAILED", "CANCELLED"].includes(e.status);
function duration(e: S["Execution"]) {
  return e.started_at && e.completed_at
    ? ((Date.parse(e.completed_at) - Date.parse(e.started_at)) / 1000).toFixed(
        1,
      ) + "s"
    : "—";
}
export function RunList({ compact = false }: { compact?: boolean }) {
  return (
    <Listing<S["Execution"]>
      path="executions"
      poll={compact ? 15000 : 6000}
      limit={compact ? 6 : 25}
      filters={
        compact
          ? {}
          : {
              status: [
                "PENDING",
                "RUNNING",
                "CANCELLING",
                "CANCELLED",
                "SUCCEEDED",
                "FAILED",
              ],
              trigger_type: ["API", "MANUAL", "SCHEDULE"],
              workflow_id: "Workflow UUID",
              workflow_version_id: "Version UUID",
              from: "ISO date and time",
              to: "ISO date and time",
            }
      }
      empty="No executions yet. Publish a workflow to start a run."
    >
      {(rows) => (
        <Table
          heads={[
            "Execution",
            "Status",
            "Trigger",
            "Tasks",
            ...(compact ? [] : ["Version", "Duration"]),
            "Created",
          ]}
        >
          {rows.map((e) => (
            <tr key={e.id}>
              <td>
                <Link className="mono" to={"/executions/" + e.id}>
                  {e.id.slice(0, 8)}
                </Link>
              </td>
              <td>
                <Badge value={e.status} />
              </td>
              <td>{e.trigger_type}</td>
              <td>
                {e.state_version === "0"
                  ? "Initializing"
                  : e.counts.succeeded + " / " + e.counts.total}
              </td>
              {!compact && (
                <>
                  <td>
                    <CopyID text={e.workflow_version_id} />
                  </td>
                  <td>{duration(e)}</td>
                </>
              )}
              <td>{time(e.created_at)}</td>
            </tr>
          ))}
        </Table>
      )}
    </Listing>
  );
}
export function Executions() {
  return (
    <>
      <Title
        name="Executions"
        sub="Track submitted runs across published versions."
      />
      <RunList />
    </>
  );
}
function Logs({ id, ms }: { id: string; ms: number }) {
  const [level, filter] = useState(""),
    [search, find] = useState(""),
    [seq, after] = useState(""),
    [follow, toggle] = useState(true);
  const q = useData<Page<S["TaskLog"]>>(
    params("attempts/" + id + "/logs", {
      level,
      sequence_after: seq,
      limit: "100",
    }),
    follow ? ms : 0,
  );
  const view = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (follow && view.current)
      view.current.scrollTop = view.current.scrollHeight;
  }, [follow, q.data]);
  return (
    <div className="stack">
      <small>Logs may be partial · up to 100 entries per page</small>
      <div className="row">
        <select
          aria-label="Level"
          value={level}
          onChange={(e) => {
            filter(e.target.value);
            after("");
          }}
        >
          <option value="">All levels</option>
          <Choices items={["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]} />
        </select>
        <input
          type="search"
          aria-label="Search loaded logs"
          placeholder="Search loaded logs"
          value={search}
          onChange={(e) => find(e.target.value)}
        />
        <label className="row">
          <input
            type="checkbox"
            checked={follow}
            onChange={(e) => toggle(e.target.checked)}
          />
          Follow
        </label>
        <Sync q={q} />
      </div>
      <State q={q} />
      <div className="logs" ref={view}>
        {q.data?.items
          .filter((l) => l.message.toLowerCase().includes(search.toLowerCase()))
          .map((l) => (
            <div key={l.sequence_number}>
              <small>
                {time(l.emitted_at)} · {l.level} · #{l.sequence_number}
              </small>
              {l.message}
              <details>
                <summary>Attributes</summary>
                <Code value={l.attributes} />
              </details>
            </div>
          ))}
        {q.data && !q.data.items.length && "No entries for this attempt."}
      </div>
      <div className="row">
        {seq && <button onClick={() => after("")}>First page</button>}
        {q.data?.has_more && (
          <button onClick={() => after(q.data!.items.at(-1)!.sequence_number)}>
            Next logs
          </button>
        )}
      </div>
    </div>
  );
}
function TaskDetail({
  task: t,
  path,
  ms,
}: {
  task: S["Task"];
  path: string;
  ms: number;
}) {
  const [tab, choose] = useState("Output"),
    [id, pick] = useState("");
  const attempts = useAll<S["Attempt"]>(
    path + "/tasks/" + t.id + "/attempts",
    ms,
  );
  const output = t.output,
    selected = id || attempts.data?.[0]?.id;
  const [clock, tick] = useState(Date.now());
  useEffect(() => {
    if (t.next_retry_at) {
      const timer = setInterval(() => tick(Date.now()), 1000);
      return () => clearInterval(timer);
    }
  }, [t.next_retry_at]);
  return (
    <div className="stack">
      <div className="between">
        <h2>{t.node_id}</h2>
        <Badge value={t.status} />
      </div>
      <div className="muted">
        Attempt {t.attempt_count} / {t.max_attempts} · State v{t.state_version}
      </div>
      {t.wait_reason && <p>{t.wait_reason}</p>}
      {t.next_retry_at && (
        <p>
          Next retry {time(t.next_retry_at)} · ~
          {Math.max(0, Math.ceil((Date.parse(t.next_retry_at) - clock) / 1000))}
          s
        </p>
      )}
      {t.error_details && <Code value={t.error_details} />}
      <div className="row">
        {["Output", "Inputs", "Attempts", "Logs"].map((v) => (
          <button key={v} aria-pressed={tab === v} onClick={() => choose(v)}>
            {v}
          </button>
        ))}
      </div>
      {tab === "Output" && (
        <>
          <Code value={output} />
          {object(output) && typeof output.artifact_id === "string" && (
            <Action
              action={() =>
                download(
                  "artifacts/" +
                    encodeURIComponent(String(output.artifact_id)) +
                    "/download",
                  String(output.artifact_id),
                )
              }
            >
              <Download />
              Download artifact
            </Action>
          )}
        </>
      )}
      {tab === "Inputs" && <Code value={t.resolved_inputs} />}
      <State q={attempts} />
      {tab === "Attempts" &&
        attempts.data?.map((a) => (
          <div key={a.id} className="rule">
            <Badge value={a.status} /> Attempt {a.attempt_number ?? "unclaimed"}{" "}
            · Dispatch {a.dispatch_generation}
            <small>
              Dispatched {time(a.dispatched_at)}
              <br />
              Claimed {time(a.claimed_at)}
              <br />
              Deadline {time(a.deadline_at)}
              <br />
              Completed {time(a.completed_at)}
            </small>
            {a.worker_session_id && (
              <>
                Worker session <CopyID text={a.worker_session_id} full />
              </>
            )}
            {a.error_code && (
              <>
                <p>{a.error_code}</p>
                <Code value={a.error_details} />
              </>
            )}
            <button
              onClick={() => {
                pick(a.id);
                choose("Logs");
              }}
            >
              View logs
            </button>
          </div>
        ))}
      {tab === "Logs" && selected && (
        <>
          <select
            aria-label="Attempt"
            value={selected}
            onChange={(e) => pick(e.target.value)}
          >
            {attempts.data?.map((a) => (
              <option key={a.id} value={a.id}>
                {a.attempt_number ?? "Unclaimed"} · {a.status} · {a.id}
              </option>
            ))}
          </select>
          <Logs key={selected} id={selected} ms={ms} />
        </>
      )}
      {["Logs", "Attempts"].includes(tab) && !attempts.data?.length && (
        <small>No attempts recorded</small>
      )}
      <small>
        Started {time(t.started_at)} · Ended {time(t.completed_at)}
      </small>
    </div>
  );
}
export function RunPage() {
  const { id } = useParams(),
    path = "executions/" + id,
    q = useData<S["Execution"]>(path, 2500, terminal),
    run = q.data;
  const pinned = usePinned(run?.workflow_version_id || ""),
    v = pinned.data;
  const ms = run && terminal(run) ? 0 : 2500;
  const status = useStream(path, !!run && !!ms);
  const tasks = useAll<S["Task"]>(path + "/tasks", ms),
    [selected, pick] = useState(""),
    [modal, show] = useState(""),
    [requested, mark] = useState(false);
  const syncing =
    !!run &&
    !ms &&
    (tasks.data?.length !== run.counts.total ||
      tasks.data?.some(
        (task) =>
          !["SUCCEEDED", "FAILED", "CANCELLED", "SKIPPED"].includes(
            task.status,
          ),
      ));
  function refreshDetails() {
    return client.invalidateQueries({
      predicate: ({ queryKey }) =>
        queryKey.some(
          (k) =>
            typeof k === "string" &&
            (k.startsWith(path + "/") || k.startsWith("attempts/")),
        ),
    });
  }
  useEffect(() => {
    if (!ms) void refreshDetails();
  }, [ms, path]);
  if (!run) return <State q={q} />;
  const t = tasks.data?.find((t) => t.node_id === selected) || tasks.data?.[0];
  return (
    <>
      <Link to="/executions">← Executions</Link>
      <Title
        name={v?.definition.name || "Execution"}
        sub={<CopyID text={run.id} full />}
      >
        <small role="status">{ms ? status : run.status}</small>
        <Sync
          q={{
            ...q,
            refetch: () => Promise.all([q.refetch(), refreshDetails()]),
          }}
        />
        <button disabled={!v} onClick={() => show("rerun")}>
          <RotateCcw />
          Rerun
        </button>
        {!!ms && (
          <button
            className="danger"
            disabled={requested || run.status === "CANCELLING"}
            onClick={() => show("cancel")}
          >
            <Square />
            {requested ? "Cancellation requested" : "Cancel"}
          </button>
        )}
      </Title>
      <State q={q} />
      <State q={pinned} />
      {modal === "rerun" && v && (
        <RunDialog run={run} version={v} close={() => show("")} />
      )}
      {modal === "cancel" && (
        <Modal title="Cancel this run?" close={() => show("")}>
          <Form
            label="Request cancellation"
            submit={async (f) => {
              await write(path + "/cancel", {
                reason: field(f, "reason") || null,
              });
              mark(true);
              show("");
            }}
          >
            <p>Cancellation cannot reverse external side effects.</p>
            <label>
              Reason
              <input name="reason" maxLength={500} />
            </label>
          </Form>
        </Modal>
      )}
      <section className="stack">
        <div className="between">
          <div className="row">
            {syncing ? (
              <small>Refreshing task results…</small>
            ) : (
              <Badge value={run.status} />
            )}
            {v && (
              <Link
                to={"/workflows/" + v.workflow_id + "/versions/" + v.version}
              >
                Version {v.version}
              </Link>
            )}
            {run.trigger_type} · {time(run.created_at)}
          </div>
          <small>
            Duration {duration(run)} · Started {time(run.started_at)} · Ended{" "}
            {time(run.completed_at)}
          </small>
        </div>
        <div className="row">
          {Object.entries(run.counts)
            .filter(([k, n]) => k === "total" || n > 0)
            .map(([key, count]) => (
              <span key={key}>
                {count} {key.replaceAll("_", " ")}
              </span>
            ))}
        </div>
        {run.failure_reason && <p role="alert">{run.failure_reason}</p>}
      </section>
      <State q={tasks} />
      <div className="studio run">
        <div className="graphwrap">
          {v && (
            <Graph
              graph={v.definition}
              layout={v.editor_layout}
              select={pick}
              selected={t?.node_id || ""}
              status={Object.fromEntries(
                tasks.data?.map((t) => [t.node_id, t.status]) || [],
              )}
            />
          )}
        </div>
        <div className="inspector">
          {t ? (
            <>
              <select
                aria-label="Select task"
                value={t.node_id}
                onChange={(e) => pick(e.target.value)}
              >
                <Choices items={tasks.data?.map((t) => t.node_id) || []} />
              </select>
              <TaskDetail key={t.id} task={t} path={path} ms={ms} />
            </>
          ) : (
            <Empty>
              {run.state_version === "0"
                ? "Accepted · awaiting initialization"
                : "Waiting for task snapshot"}
            </Empty>
          )}
        </div>
      </div>
      <details>
        <summary>Task states</summary>Pending tasks await prerequisites. Ready
        and dispatched tasks await a worker claim. Running tasks have a lease.
        Retry wait means a retry is scheduled. Succeeded, failed, skipped and
        cancelled are final.
      </details>
      <section>
        <h2>Event timeline</h2>
        <Listing<S["History"]>
          path={path + "/events"}
          poll={ms}
          filters={{ type: "Event type", task_id: "Task UUID" }}
        >
          {(events) =>
            events.map((e) => (
              <details key={e.id}>
                <summary>
                  {time(e.created_at)} · {e.event_type} · {e.old_state || "—"} →{" "}
                  {e.new_state}{" "}
                  {
                    tasks.data?.find((t) => t.id === e.task_execution_id)
                      ?.node_id
                  }
                </summary>
                <Code value={e} />
              </details>
            ))
          }
        </Listing>
      </section>
    </>
  );
}
