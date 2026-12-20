import { useEffect, useState } from "react";
import { Database, HardDrive, Layers, Radio, RefreshCw } from "lucide-react";

const services = {
  postgres: ["PostgreSQL", "Durable state", Database],
  kafka: ["Kafka", "Event broker", Radio],
  storage: ["Object storage", "Artifacts", HardDrive],
  valkey: ["Valkey", "Optional cache", Layers],
} as const;

type Health = {
  status: string;
  dependencies: Record<keyof typeof services, string>;
};

export function Overview() {
  const [revision, refresh] = useState(0);
  const [health, setHealth] = useState<Health | null>();
  useEffect(() => {
    const controller = new AbortController();
    fetch("/health/ready", {
      signal: AbortSignal.any([controller.signal, AbortSignal.timeout(6000)]),
    })
      .then(async (response) => {
        const data: Health = await response.json();
        if (!data.dependencies) throw Error();
        if (!controller.signal.aborted) setHealth(data);
      })
      .catch(() => {
        if (!controller.signal.aborted) setHealth(null);
      });
    return () => controller.abort();
  }, [revision]);
  const status =
    health?.status ?? (health === null ? "Connection failed" : "Checking…");
  return (
    <section>
      <h1>Overview</h1>
      <p>Check the local services that support the Orchestra API.</p>
      <article>
        <div className="row">
          <h2>API readiness</h2>
          <span role="status" className={status}>
            {status === "ok" ? "Ready" : status}
          </span>
          <button
            disabled={health === undefined}
            onClick={() => {
              setHealth(undefined);
              refresh(revision + 1);
            }}
          >
            <RefreshCw size={15} />
            Refresh
          </button>
        </div>
        {health &&
          (Object.keys(services) as (keyof typeof services)[]).map((key) => {
            const [name, description, Icon] = services[key];
            const state = health.dependencies[key];
            return (
              <div key={key} className="row">
                <Icon size={21} />
                <div>
                  {name}
                  <small>{description}</small>
                </div>
                <span className={state}>
                  {state === "ok" ? "Connected" : "Unavailable"}
                </span>
              </div>
            );
          })}
      </article>
      <p>
        Workflow and task management are unavailable in this foundation build.
      </p>
    </section>
  );
}
