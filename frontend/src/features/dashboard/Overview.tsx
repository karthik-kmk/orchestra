import { Link } from "react-router-dom";
import {
  Workflow,
  Activity,
  Server,
  CircleCheck,
  CircleAlert,
  Plus,
  ArrowUpRight,
} from "lucide-react";
import { useData, type S } from "../../lib/api";
import { useUser } from "../../lib/user";
import { Title, Sync, State, Badge, time } from "../../components/ui";
import { RunList } from "../executions/Executions";
export function Overview() {
  const q = useData<S["Overview"]>("overview", 15000),
    u = useUser(),
    health = useData<{ dependencies: Record<string, string> }>(
      "/health/ready",
      30000,
    );
  return (
    <>
      <Title name="Overview" sub="Workflow activity and infrastructure health">
        <Sync q={q} />
        {u.edit && (
          <Link className="button primary" to="/workflows?new=1">
            <Plus />
            New workflow
          </Link>
        )}
      </Title>
      <State q={q} />
      {q.data && (
        <>
          <div className="metrics">
            {(
              [
                ["workflows", "Workflows", Workflow],
                ["active_executions", "Active runs", Activity],
                ["healthy_workers", "Healthy workers", Server],
                ["recent_succeeded", "Succeeded", CircleCheck],
                ["recent_failed", "Failed", CircleAlert],
              ] as const
            ).map(([key, name, Icon]) => (
              <section key={key}>
                <div className="row">
                  <Icon />
                  {name}
                </div>
                <b>{q.data.counts[key]}</b>
                {key.startsWith("recent") && (
                  <small>
                    Last {q.data.recent_execution_window_seconds / 3600}h
                  </small>
                )}
              </section>
            ))}
          </div>
          <small>Snapshot · {time(q.data.as_of)}</small>
        </>
      )}
      <div className="overview">
        <section>
          <div className="between">
            <h2>Recent executions</h2>
            <Link to="/executions">
              View all <ArrowUpRight />
            </Link>
          </div>
          <RunList compact />
        </section>
        <div className="stack">
          <section>
            <h2>API dependencies</h2>
            <State q={health} />
            {health.data &&
              Object.entries(health.data.dependencies).map(([name, v]) => (
                <div className="between rule" key={name}>
                  {name}
                  <Badge value={v === "ok" ? "CONNECTED" : v} />
                </div>
              ))}
          </section>
          <section>
            <h2>Explore</h2>
            {[
              ["tasks", "Browse registered tasks"],
              ["workers", "Inspect worker capacity"],
              ["schedules", "Review schedules"],
            ].map(([path, name]) => (
              <Link className="between rule" key={path} to={"/" + path}>
                {name}
                <ArrowUpRight />
              </Link>
            ))}
          </section>
        </div>
      </div>
    </>
  );
}
