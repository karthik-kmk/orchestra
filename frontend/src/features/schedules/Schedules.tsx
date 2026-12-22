import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Link, useParams, useNavigate } from "react-router-dom";
import { Plus } from "lucide-react";
import {
  Action,
  Badge,
  Code,
  Form,
  Modal,
  Table,
  Title,
  Listing,
  State,
  Choices,
  CopyID,
  time,
  field,
} from "../../components/ui";
import { Schema } from "../../components/Schema";
import {
  Problem,
  useAll,
  useData,
  write,
  revision,
  type S,
  type Obj,
} from "../../lib/api";
import { usePinned } from "../../lib/registry";
import { useUser } from "../../lib/user";
import { dict, initial } from "../../lib/schema";
type Schedule = S["Schedule"];
function Edit({
  existing,
  tag,
  close,
}: {
  existing?: Schedule;
  tag?: string;
  close: () => void;
}) {
  const [base, rebase] = useState({ existing, tag });
  const [remote, compare] = useState<{ data: Schedule; tag: string }>();
  const nav = useNavigate(),
    [id] = useState(() => existing?.id || crypto.randomUUID()),
    workflows = useAll<S["WorkflowView"]>("workflows?archived=false");
  const pinned = usePinned(existing?.workflow_version_id || "");
  const [workflow, choose] = useState<string>(),
    current = workflow ?? pinned.data?.workflow_id ?? "",
    versions = useAll<S["Summary"]>(
      current ? "workflows/" + current + "/versions" : "",
    );
  const [target, pick] = useState(existing?.workflow_version_id || ""),
    v = versions.data?.find((v) => v.id === target),
    version = useData<S["VersionView"]>(
      v ? "workflows/" + current + "/versions/" + v.version : "",
    );
  const [kind, type] = useState(existing?.schedule_type || "ONCE"),
    [cron, change] = useState(existing?.cron_expression || "0 9 * * 1-5"),
    [date, stamp] = useState(existing?.run_at || ""),
    [inputs, set] = useState<Obj | undefined>(existing?.inputs);
  const schema = version.data?.definition.parameters_schema || {};
  const [policy, policySet] = useState(existing?.misfire_policy || "LATEST");
  return (
    <Modal title={existing ? "Edit schedule" : "New schedule"} close={close}>
      <Form
        label={existing ? "Save schedule" : "Create schedule"}
        disabled={!version.data || version.data.id !== target}
        submit={async (f) => {
          if (
            kind === "ONCE" &&
            (!/(Z|[+-]\d\d:\d\d)$/.test(date) || isNaN(Date.parse(date)))
          )
            throw Error("Include a UTC Z or numeric offset.");
          if (
            kind === "CRON" &&
            (cron.trim().split(/\s+/).length !== 5 ||
              !/^[-\w*,/ ]+$/.test(cron))
          )
            throw Error("Use five standard cron fields.");
          const body: Obj = {
            name: field(f, "name"),
            workflow_version_id: target,
            schedule_type: kind,
            timezone: field(f, "timezone"),
            inputs: inputs ?? dict(initial(schema)),
            overlap_policy: field(f, "overlap"),
            misfire_policy: policy,
            max_catch_up: Number(field(f, "cap")),
            enabled: f.has("enabled"),
          };
          if (kind === "ONCE") body.run_at = date;
          else body.cron_expression = cron;
          if (base.existing && base.existing.schedule_type !== kind)
            body[kind === "ONCE" ? "cron_expression" : "run_at"] = null;
          try {
            const row = existing
              ? await write<Schedule>(
                  "schedules/" + id,
                  body,
                  "PATCH",
                  base.tag,
                )
              : await write<Schedule>("schedules", { ...body, id });
            close();
            nav("/schedules/" + row.id);
          } catch (error) {
            if (error instanceof Problem && [412, 428].includes(error.status))
              compare(await revision<Schedule>("schedules/" + id));
            throw error;
          }
        }}
      >
        <label>
          Name
          <input
            name="name"
            defaultValue={existing?.name}
            required
            maxLength={150}
          />
        </label>
        <State q={workflows} />
        {existing && <State q={pinned} />}
        <label>
          Workflow
          <select
            aria-label="Workflow"
            required
            value={current}
            onChange={(e) => {
              choose(e.target.value);
              pick("");
            }}
          >
            <option value="">Choose workflow</option>
            {workflows.data
              ?.filter((w) => w.latest_version)
              .map((w) => (
                <option value={w.id} key={w.id}>
                  {w.name}
                </option>
              ))}
          </select>
        </label>
        {current && <State q={versions} />}
        <label>
          Published version
          <select
            aria-label="Published version"
            required
            value={target}
            onChange={(e) => pick(e.target.value)}
          >
            <option value="">Choose exact version</option>
            {versions.data?.map((v) => (
              <option key={v.id} value={v.id}>
                Version {v.version} · {v.id.slice(0, 8)}
              </option>
            ))}
          </select>
        </label>
        {target && <State q={version} />}
        {version.data && (
          <Schema
            schema={schema}
            set={set}
            value={inputs ?? dict(initial(schema))}
          />
        )}
        <div className="columns">
          <label>
            Schedule type
            <select
              aria-label="Schedule type"
              value={kind}
              onChange={(e) =>
                type(e.target.value === "ONCE" ? "ONCE" : "CRON")
              }
            >
              <Choices items={["ONCE", "CRON"]} />
            </select>
          </label>
          <label>
            Time zone
            <input
              name="timezone"
              list="zones"
              defaultValue={existing?.timezone || "UTC"}
              required
            />
            <datalist id="zones">
              <Choices items={["UTC", ...Intl.supportedValuesOf("timeZone")]} />
            </datalist>
          </label>
        </div>
        {kind === "ONCE" ? (
          <label>
            Run at · ISO with offset
            <input
              aria-label="Run time"
              value={date}
              required
              placeholder="YYYY-MM-DDTHH:mm:ssZ"
              onChange={(e) => stamp(e.target.value)}
            />
            {!isNaN(Date.parse(date)) && (
              <small>
                {new Date(date).toUTCString()} · Local{" "}
                {new Date(date).toLocaleString()}
              </small>
            )}
          </label>
        ) : (
          <label>
            Cron expression
            <input
              list="cron"
              value={cron}
              onChange={(e) => change(e.target.value)}
              required
            />
            <datalist id="cron">
              <Choices
                items={["* * * * *", "0 * * * *", "0 9 * * 1-5", "0 0 * * *"]}
              />
            </datalist>
            <small>
              Minute · hour · day · month · weekday. Server calculates next run
              after save.
            </small>
          </label>
        )}
        <div className="columns">
          <label>
            Overlap
            <select
              name="overlap"
              defaultValue={existing?.overlap_policy || "QUEUE"}
            >
              <Choices items={["ALLOW", "QUEUE", "SKIP"]} />
            </select>
          </label>
          <label>
            Misfire
            <select
              value={policy}
              onChange={(e) =>
                policySet(
                  e.target.value === "LATEST"
                    ? "LATEST"
                    : e.target.value === "SKIP"
                      ? "SKIP"
                      : "CATCH_UP",
                )
              }
            >
              <Choices items={["SKIP", "LATEST", "CATCH_UP"]} />
            </select>
          </label>
        </div>
        <small>
          Accepted runs count as active before initialization. Missed slots can
          be skipped, reduced to the latest or caught up within the limit.
        </small>
        <label>
          Catch-up limit
          <input
            type="number"
            min={1}
            max={100}
            name="cap"
            defaultValue={existing?.max_catch_up || 10}
            required
          />
        </label>
        <label className="row">
          <input
            name="enabled"
            type="checkbox"
            defaultChecked={existing?.enabled ?? true}
          />
          Enabled
        </label>{" "}
        {base.existing && (
          <small>Editing revision {base.existing.revision}</small>
        )}
        {remote && (
          <section>
            <h3>Server revision {remote.data.revision}</h3>
            <Code value={remote.data} />
            <p>
              Close to discard edits, or compare with the form above before
              saving again.
            </p>
            <button
              type="button"
              disabled={!!remote.data.archived_at}
              onClick={() => {
                rebase({ existing: remote.data, tag: remote.tag });
                compare(undefined);
              }}
            >
              Reapply local changes
            </button>
          </section>
        )}
      </Form>
    </Modal>
  );
}
const status = (s: Schedule) =>
  s.archived_at
    ? "ARCHIVED"
    : !s.enabled
      ? "DISABLED"
      : s.next_run_at
        ? "ENABLED"
        : "EXHAUSTED";
export function Schedules() {
  const id = useParams()["*"],
    path = "schedules/" + id,
    nav = useNavigate(),
    [modal, edit] = useState<{ existing?: Schedule; tag?: string }>(),
    u = useUser();
  const q = useQuery({
    queryKey: [path],
    enabled: !!id,
    queryFn: ({ signal }) => revision<Schedule>(path, { signal }),
    refetchInterval: (query) => (query.state.error ? false : 15000),
  });
  const s = q.data?.data,
    tag = q.data?.tag;
  return (
    <>
      {modal && <Edit {...modal} close={() => edit(undefined)} />}
      {!id ? (
        <>
          <Title
            name="Schedules"
            sub="Run pinned workflow versions at specific times."
          >
            {u.edit && (
              <button className="primary" onClick={() => edit({})}>
                <Plus />
                New schedule
              </button>
            )}
          </Title>
          <Listing<Schedule>
            path="schedules"
            filters={{
              enabled: ["true", "false"],
              schedule_type: ["ONCE", "CRON"],
              archived: ["false", "true"],
              workflow_version_id: "Version UUID",
            }}
            poll={15000}
          >
            {(rows) => (
              <Table
                heads={[
                  "Schedule",
                  "Status",
                  "Rule",
                  "Next run",
                  "Last scheduled",
                  "Overlap",
                ]}
              >
                {rows.map((r) => (
                  <tr key={r.id}>
                    <td>
                      <Link to={"/schedules/" + r.id}>{r.name}</Link>
                    </td>
                    <td>
                      <Badge value={status(r)} />
                    </td>
                    <td>
                      {r.cron_expression || "Once"} · {r.timezone}
                    </td>
                    <td>{time(r.next_run_at)}</td>
                    <td>{time(r.last_scheduled_at)}</td>
                    <td>{r.overlap_policy}</td>
                  </tr>
                ))}
              </Table>
            )}
          </Listing>
        </>
      ) : (
        <>
          <Link to="/schedules">← Schedules</Link>
          <State q={q} />
          {s && (
            <>
              <Title
                name={s.name}
                sub={"Revision " + s.revision + " · " + s.timezone}
              >
                {u.edit && !s.archived_at && (
                  <>
                    <button onClick={() => edit({ existing: s, tag })}>
                      Edit
                    </button>
                    <Action
                      confirm={
                        s.enabled
                          ? "Disable future starts and queue release?"
                          : undefined
                      }
                      action={() =>
                        write(path, { enabled: !s.enabled }, "PATCH", tag)
                      }
                    >
                      {s.enabled ? "Disable" : "Enable"}
                    </Action>
                    <Action
                      className="danger"
                      confirm={
                        "Archive " +
                        s.name +
                        " and skip queued occurrences? Accepted runs continue."
                      }
                      action={async () => {
                        await write(path, undefined, "DELETE", tag);
                        nav("/schedules");
                      }}
                    >
                      Archive
                    </Action>
                  </>
                )}
              </Title>
              <section className="stack">
                <div className="row">
                  <Badge value={status(s)} />
                  {s.cron_expression || s.run_at} · {s.overlap_policy} ·{" "}
                  {s.misfire_policy} (limit {s.max_catch_up})
                </div>
                <div>
                  Version <CopyID text={s.workflow_version_id} full />
                </div>
                <div>
                  Next run {s.next_run_at || "—"} · Last scheduled{" "}
                  {s.last_scheduled_at || "—"}
                </div>
              </section>
              <h2>Occurrence history</h2>
              <Listing<S["Occurrence"]>
                path={path + "/occurrences"}
                filters={{
                  status: ["ACCEPTED", "QUEUED", "SKIPPED"],
                  from: "ISO date and time",
                  to: "ISO date and time",
                }}
                poll={5000}
              >
                {(rows) => (
                  <Table
                    heads={[
                      "Scheduled UTC",
                      "Status",
                      "Version",
                      "Revision",
                      "Accepted",
                      "Execution",
                    ]}
                  >
                    {rows.map((r) => (
                      <tr key={r.id}>
                        <td>{r.scheduled_at}</td>
                        <td>
                          <Badge value={r.status} /> {r.reason}
                        </td>
                        <td>
                          <CopyID text={r.workflow_version_id} />
                        </td>
                        <td>{r.schedule_revision}</td>
                        <td>{time(r.accepted_at)}</td>
                        <td>
                          {r.status === "ACCEPTED" ? (
                            <Link to={"/executions/" + r.execution_id}>
                              {r.execution_id.slice(0, 8)}
                            </Link>
                          ) : (
                            "—"
                          )}
                        </td>
                      </tr>
                    ))}
                  </Table>
                )}
              </Listing>
            </>
          )}
        </>
      )}
    </>
  );
}
