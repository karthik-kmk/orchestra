import { useState } from "react";
import { Plus } from "lucide-react";
import {
  Action,
  Badge,
  Code,
  CopyID,
  Form,
  Listing,
  Modal,
  Table,
  Title,
  Choices,
  time,
  field,
} from "../../components/ui";
import { write, type S, type Obj } from "../../lib/api";
const roles = ["ADMIN", "DEVELOPER", "OPERATOR"],
  active = ["true", "false"];
export function Users() {
  const [user, edit] = useState<S["User"] | null>(),
    close = () => edit(undefined);
  return (
    <>
      <Title name="Users" sub="Manage workspace membership and permissions.">
        <button className="primary" onClick={() => edit(null)}>
          <Plus />
          New user
        </button>
      </Title>
      {user !== undefined && (
        <Modal title={user ? "Edit user" : "New user"} close={close}>
          <Form
            label={user ? "Update user" : "Create user"}
            submit={async (f) => {
              const enabled = f.has("active"),
                role = field(f, "role"),
                data: Obj = { role, display_name: field(f, "name") };
              if (field(f, "password")) data.password = field(f, "password");
              if (user) {
                if (
                  ((user.is_active && !enabled) || role !== user.role) &&
                  !confirm("Change access for " + user.email + "?")
                )
                  return;
                await write(
                  "users/" + user.id,
                  { ...data, is_active: enabled },
                  "PATCH",
                );
              } else
                await write("users", {
                  ...data,
                  email: field(f, "email"),
                  active: enabled,
                });
              close();
            }}
          >
            <label>
              Display name
              <input required name="name" defaultValue={user?.display_name} />
            </label>
            {!user && (
              <label>
                Email
                <input required type="email" name="email" />
              </label>
            )}
            <label>
              Role
              <select name="role" defaultValue={user?.role || "OPERATOR"}>
                <Choices items={roles} />
              </select>
            </label>
            <label>
              {user ? "Replacement password (optional)" : "Password"}
              <input
                type="password"
                autoComplete="new-password"
                required={!user}
                minLength={12}
                maxLength={256}
                name="password"
              />
              <small>12 to 256 characters</small>
            </label>
            <label className="row">
              <input
                type="checkbox"
                name="active"
                defaultChecked={user?.is_active ?? true}
              />
              Active
            </label>
          </Form>
        </Modal>
      )}
      <Listing<S["User"]>
        path="users"
        filters={{ search: "Search members", role: roles, active }}
      >
        {(rows) => (
          <Table heads={["User", "Role", "Access", "Joined", "Manage"]}>
            {rows.map((x) => (
              <tr key={x.id}>
                <td>
                  {x.display_name}
                  <small>{x.email}</small>
                </td>
                <td>{x.role}</td>
                <td>
                  <Badge value={x.is_active ? "ACTIVE" : "DISABLED"} />
                </td>
                <td>{time(x.created_at)}</td>
                <td>
                  <button onClick={() => edit(x)}>Edit</button>
                </td>
              </tr>
            ))}
          </Table>
        )}
      </Listing>
    </>
  );
}
const scopes = {
  WORKER: ["register", "heartbeat", "disconnect", "claim", "renew", "logs"].map(
    (s) => "worker:" + s,
  ),
  SERVICE: ["credentials:introspect", "schedules:manage", "executions:control"],
};
function Issue({ close }: { close: () => void }) {
  const [token, reveal] = useState(""),
    [type, choose] = useState<S["Principal"]>("WORKER");
  return (
    <Modal
      close={close}
      title={token ? "Copy your credential" : "New credential"}
    >
      {token ? (
        <div className="stack">
          <p>Shown only once. Copy now and store in your secret manager.</p>
          <CopyID text={token} full />
          <button onClick={close}>Done</button>
        </div>
      ) : (
        <Form
          label="Issue credential"
          submit={async (f) => {
            const selected = f.getAll("scope");
            if (!selected.length) throw Error("Choose at least one scope.");
            const expires = field(f, "expires");
            const created = await write<S["CredentialCreated"]>(
              "service-credentials",
              {
                name: field(f, "name"),
                principal_type: type,
                scopes: selected,
                allowed_namespaces: field(f, "names")
                  .split(",")
                  .map((s) => s.trim())
                  .filter(Boolean),
                expires_at: expires
                  ? new Date(expires).toISOString()
                  : undefined,
              },
            );
            reveal(created.token);
          }}
        >
          <label>
            Name
            <input name="name" required maxLength={150} />
          </label>
          <label>
            Principal type
            <select
              value={type}
              onChange={(e) =>
                choose(e.target.value === "SERVICE" ? "SERVICE" : "WORKER")
              }
            >
              <Choices items={Object.keys(scopes)} />
            </select>
          </label>
          <fieldset>
            <legend>Allowed scopes</legend>
            {scopes[type].map((s) => (
              <label className="row" key={s}>
                <input type="checkbox" name="scope" value={s} />
                {s}
              </label>
            ))}
          </fieldset>
          <label>
            Namespaces
            <input
              aria-label="Namespaces"
              placeholder="Comma-separated prefixes"
              name="names"
              required={type === "WORKER"}
            />
          </label>
          <label>
            Expires · local time
            <input name="expires" type="datetime-local" />
          </label>
        </Form>
      )}
    </Modal>
  );
}
export function Credentials() {
  const [open, show] = useState(false);
  return (
    <>
      <Title
        name="Service Credentials"
        sub="Grant scoped access to workers and services."
      >
        <button className="primary" onClick={() => show(true)}>
          <Plus />
          New credential
        </button>
      </Title>
      {open && <Issue close={() => show(false)} />}
      <Listing<S["ServiceCredential"]>
        path="service-credentials"
        filters={{ principal_type: Object.keys(scopes), active }}
      >
        {(rows) => (
          <Table
            heads={[
              "Principal",
              "Scopes",
              "Namespaces",
              "Last use",
              "Expires",
              "Status",
            ]}
          >
            {rows.map((x) => (
              <tr key={x.id}>
                <td>
                  {x.name}
                  <small>{x.principal_type}</small>
                </td>
                <td>{x.scopes.join(", ")}</td>
                <td>{x.allowed_namespaces.join(", ") || "—"}</td>
                <td>{time(x.last_used_at)}</td>
                <td>{time(x.expires_at)}</td>
                <td>
                  {x.revoked_at ? (
                    "Revoked " + time(x.revoked_at)
                  ) : x.expires_at && Date.parse(x.expires_at) < Date.now() ? (
                    "Expired"
                  ) : (
                    <Action
                      className="danger"
                      confirm={
                        "Revoke " +
                        x.name +
                        "? Clients using it will lose access."
                      }
                      action={() =>
                        write("service-credentials/" + x.id + "/revoke", {})
                      }
                    >
                      Revoke
                    </Action>
                  )}
                </td>
              </tr>
            ))}
          </Table>
        )}
      </Listing>
    </>
  );
}
export function Audit() {
  return (
    <>
      <Title name="Audit Logs" sub="Read-only history of access and changes." />
      <Listing<S["AuditLog"]>
        path="audit-logs"
        filters={{
          action: "Action",
          actor_id: "Actor UUID",
          resource_type: "Resource type",
          from: "ISO date and time",
          to: "ISO date and time",
        }}
      >
        {(rows) => (
          <Table
            heads={[
              "Action",
              "Actor",
              "Resource",
              "Outcome",
              "Correlation",
              "Time",
            ]}
          >
            {rows.map((x) => {
              const actor = x.actor_user_id || x.actor_credential_id;
              return (
                <tr key={x.id}>
                  <td>
                    <details>
                      <summary>{x.action}</summary>
                      <Code value={x.details} />
                    </details>
                  </td>
                  <td>{actor ? <CopyID text={actor} /> : "—"}</td>
                  <td>
                    {x.resource_type}{" "}
                    {x.resource_id && <CopyID text={x.resource_id} />}
                  </td>
                  <td>
                    <Badge value={x.outcome} />
                  </td>
                  <td>
                    {x.correlation_id && <CopyID text={x.correlation_id} />}
                  </td>
                  <td>{time(x.created_at)}</td>
                </tr>
              );
            })}
          </Table>
        )}
      </Listing>
    </>
  );
}
