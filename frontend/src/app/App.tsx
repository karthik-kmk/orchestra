import { useEffect, useState, useRef } from "react";
import { QueryClientProvider } from "@tanstack/react-query";
import {
  Link,
  NavLink,
  Routes,
  Route,
  useLocation,
  useNavigate,
} from "react-router-dom";
import {
  PanelsTopLeft,
  Workflow,
  Boxes,
  Activity,
  CalendarClock,
  Server,
  UsersRound,
  KeyRound,
  ScrollText,
  PanelLeftClose,
  PanelLeftOpen,
  Menu,
  LogOut,
  Monitor,
  Moon,
  Sun,
  X,
} from "lucide-react";
import {
  session,
  client,
  csrf,
  read,
  refresh,
  logout,
  Problem,
  type S,
  useData,
} from "../lib/api";
import { UserContext, useUser } from "../lib/user";
import { Action, ErrorBox, Modal } from "../components/ui";
import { Login, Brand } from "../features/auth/Login";
import { Overview } from "../features/dashboard/Overview";
import { Workflows, WorkflowPage } from "../features/workflows/Workflows";
import { Tasks, Workers } from "../features/catalog/Catalog";
import { Executions, RunPage } from "../features/executions/Executions";
import { Schedules } from "../features/schedules/Schedules";
import { Users, Credentials, Audit } from "../features/admin/Admin";
const links = [
  ["", "Overview", PanelsTopLeft],
  ["workflows", "Workflows", Workflow],
  ["tasks", "Task Library", Boxes],
  ["executions", "Executions", Activity],
  ["schedules", "Schedules", CalendarClock],
  ["workers", "Workers", Server],
  ["users", "Users", UsersRound],
  ["credentials", "Service Credentials", KeyRound],
  ["audit", "Audit Logs", ScrollText],
] as const;
const themes = { Dark: Moon, Light: Sun, System: Monitor };
function Theme() {
  const [theme, set] = useState(localStorage.getItem("theme") || "Dark");
  useEffect(() => {
    document.documentElement.dataset.theme = theme;
    localStorage.setItem("theme", theme);
  }, [theme]);
  return (
    <div className="segments">
      {Object.entries(themes).map(([key, Icon]) => (
        <button
          key={key}
          aria-pressed={theme === key}
          title={key}
          onClick={() => set(key)}
        >
          <Icon />
        </button>
      ))}
    </div>
  );
}
export function App() {
  const [user, set] = useState<S["User"] | null>(),
    [error, fail] = useState<Error>();
  useEffect(() => {
    let current = true;
    const end = () => {
      current = false;
      set(null);
    };
    session.addEventListener("end", end);
    if (!csrf()) set(null);
    else
      refresh()
        .then(() => read<S["User"]>("auth/me"))
        .then((u) => {
          if (current) set(u);
        })
        .catch((e) => {
          if (current) {
            if (e instanceof Problem && [401, 403].includes(e.status))
              set(null);
            else fail(e);
          }
        });
    return () => {
      current = false;
      session.removeEventListener("end", end);
    };
  }, []);
  return (
    <QueryClientProvider client={client}>
      {user === undefined ? (
        <main className="login">
          {error ? (
            <ErrorBox error={error} retry={() => location.reload()} />
          ) : (
            <Brand />
          )}
        </main>
      ) : !user ? (
        <>
          <div className="appearance">
            <Theme />
          </div>
          <Login enter={set} />
        </>
      ) : (
        <Workspace initial={user} />
      )}
    </QueryClientProvider>
  );
}
function Workspace({ initial }: { initial: S["User"] }) {
  const me = useData<S["User"]>("auth/me", 60000);
  return (
    <UserContext.Provider value={me.data || initial}>
      <Shell />
    </UserContext.Provider>
  );
}
function Shell() {
  const u = useUser(),
    location = useLocation(),
    nav = useNavigate();
  const [compact, toggle] = useState(
      localStorage.getItem("compact") === "true",
    ),
    [open, show] = useState(false);
  const [profile, viewProfile] = useState(false);
  const menu = useRef<HTMLButtonElement>(null),
    close = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    if (!open) return;
    const trigger = menu.current;
    close.current?.focus();
    function resized() {
      if (window.innerWidth > 1100) show(false);
    }
    window.addEventListener("resize", resized);
    return () => {
      window.removeEventListener("resize", resized);
      trigger?.focus();
    };
  }, [open]);
  const page = links.find((l) => l[0] === location.pathname.split("/")[1]);
  useEffect(() => {
    show(false);
    document.title = (page?.[1] || "Workspace") + " · Orchestra";
  }, [location, page]);
  return (
    <div
      className={"shell " + (compact ? "compact " : "") + (open ? "open" : "")}
      data-theme={localStorage.getItem("theme") || "Dark"}
      onKeyDown={(e) => {
        if (e.key === "Escape" && !profile) show(false);
      }}
    >
      {open && (
        <button
          className="scrim"
          aria-label="Close menu"
          onClick={() => show(false)}
        />
      )}
      <aside>
        <div className="between">
          <Brand />
          <button
            className="mobile bare"
            onClick={() => show(false)}
            ref={close}
            aria-label="Close navigation"
          >
            <X />
          </button>
        </div>
        <nav>
          {links.map(([path, title, Icon], i) =>
            i >= 6 && !u.admin ? null : (
              <div key={path}>
                {(i === 0 || i === 6) && (
                  <small>{i ? "Administration" : "Workspace"}</small>
                )}
                <NavLink title={title} end={!path} to={"/" + path}>
                  <Icon />
                  <span>{title}</span>
                </NavLink>
              </div>
            ),
          )}
        </nav>
        <div className="account">
          <button
            className="avatar"
            title="Account settings"
            aria-label="Account settings"
            onClick={() => viewProfile(true)}
          >
            {u.display_name.slice(0, 2).toUpperCase()}
          </button>
          {profile && (
            <Modal title="Account settings" close={() => viewProfile(false)}>
              <div className="stack">
                <strong>{u.display_name}</strong>
                <div>{u.email}</div>
                <small>Role {u.role.toLowerCase()}</small>
                <div className="between">
                  Theme <Theme />
                </div>
                <Action
                  action={async () => {
                    await logout();
                    nav("/");
                  }}
                >
                  <LogOut aria-hidden="true" />
                  Sign out
                </Action>
              </div>
            </Modal>
          )}
          <div>
            <strong>{u.display_name}</strong>
            <small>{u.role.toLowerCase()}</small>
          </div>
          <Action
            className="bare icon"
            action={async () => {
              await logout();
              nav("/");
            }}
          >
            <LogOut aria-hidden="true" />
            <span className="sr">Sign out</span>
          </Action>
        </div>
      </aside>
      <div className="workspace" inert={open}>
        <div className="bar">
          <div className="row">
            <button
              className="mobile bare icon"
              ref={menu}
              aria-expanded={open}
              aria-label="Navigation"
              onClick={() => show(true)}
            >
              <Menu />
            </button>
            <button
              title="Toggle navigation"
              className="desktop bare icon"
              onClick={() => {
                localStorage.setItem("compact", String(!compact));
                toggle(!compact);
              }}
            >
              {compact ? <PanelLeftOpen /> : <PanelLeftClose />}
            </button>
            <Link to="/">Workspace</Link>
            <span>/</span>
            {page && <Link to={"/" + page[0]}>{page[1]}</Link>}
          </div>
          {!profile && <Theme />}
        </div>
        <main key={location.pathname}>
          <Routes>
            <Route index element={<Overview />} />
            <Route path="workflows" element={<Workflows />} />
            <Route path="workflows/:id" element={<WorkflowPage />} />
            <Route
              path="workflows/:id/versions/:version"
              element={<WorkflowPage />}
            />
            <Route path="tasks/*" element={<Tasks />} />
            <Route path="workers/*" element={<Workers />} />
            <Route path="executions" element={<Executions />} />
            <Route path="executions/:id" element={<RunPage />} />
            <Route path="schedules/*" element={<Schedules />} />
            {(
              [
                ["users", <Users />],
                ["credentials", <Credentials />],
                ["audit", <Audit />],
              ] as const
            ).map(([path, view]) => (
              <Route
                key={path}
                path={path}
                element={
                  u.admin ? view : <h1>Administrator access required</h1>
                }
              />
            ))}
            <Route
              path="*"
              element={
                <>
                  <h1>Page not found</h1>
                  <Link to="/">Return to overview</Link>
                </>
              }
            />
          </Routes>
        </main>
      </div>
    </div>
  );
}
