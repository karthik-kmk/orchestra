import {
  useState,
  useEffect,
  useRef,
  type ReactNode,
  type FormEvent,
} from "react";
import {
  ChevronLeft,
  ChevronRight,
  Copy,
  RefreshCw,
  Inbox,
  X,
  AlertCircle,
  Check,
} from "lucide-react";
import { useData, params, Problem, useAction, type Page } from "../lib/api";
export type Child = ReactNode;
export const time = (v?: string | null) =>
  v
    ? new Date(v).toLocaleString(undefined, {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      })
    : "—";
export const short = (v: string) => v.slice(0, 8);
export function CopyID({
  text,
  full = false,
}: {
  text: string;
  full?: boolean;
}) {
  const [state, set] = useState("Copy");
  return (
    <span className="mono row tight">
      <span title={text}>{full ? text : short(text)}</span>
      <button
        type="button"
        className="icon bare"
        title={state}
        aria-label={state}
        onClick={async () => {
          try {
            await navigator.clipboard.writeText(text);
            set("Copied");
          } catch {
            set("Select and copy manually");
          }
          setTimeout(() => set("Copy"), 1600);
        }}
      >
        {state === "Copied" ? <Check /> : <Copy />}
      </button>
    </span>
  );
}
export function Badge({ value }: { value?: string | null }) {
  return (
    <span className={"badge " + value}>
      {(value || "Unknown").replaceAll("_", " ").toLowerCase()}
    </span>
  );
}
export function Title({
  name,
  sub,
  children,
}: {
  name: string;
  sub?: Child;
  children?: Child;
}) {
  return (
    <header className="title">
      <div>
        <h1>{name}</h1>
        {sub && <div className="muted">{sub}</div>}
      </div>
      <div className="row">{children}</div>
    </header>
  );
}
export function ErrorBox({
  error,
  retry,
}: {
  error?: Error | null;
  retry?: () => unknown;
}) {
  if (!error) return null;
  return (
    <div role="alert" className="error">
      <AlertCircle />
      {error.message}
      {error instanceof Problem && (
        <>
          {" "}
          {error.retry > 0 && "Retry after " + error.retry + " s."}
          {error.issues.map((i, n) => (
            <div key={n}>
              {i.path} · {i.message}
            </div>
          ))}{" "}
          {error.requestId && <small>Request {error.requestId}</small>}
        </>
      )}
      {retry && (
        <button type="button" onClick={retry}>
          Try again
        </button>
      )}
    </div>
  );
}
type QueryState = {
  isPending: boolean;
  isFetching: boolean;
  error: Error | null;
  refetch: () => unknown;
  dataUpdatedAt: number;
};
export function State({ q }: { q: QueryState }) {
  return q.isPending ? (
    <div role="status" className="skeleton">
      Loading…
    </div>
  ) : (
    <ErrorBox error={q.error} retry={q.refetch} />
  );
}
export function Sync({ q }: { q: QueryState }) {
  return (
    <button
      className="bare"
      type="button"
      disabled={q.isFetching}
      onClick={() => q.refetch()}
    >
      <RefreshCw className={q.isFetching ? "spin" : ""} />
      {q.error
        ? "Stale"
        : q.dataUpdatedAt
          ? "Updated " + new Date(q.dataUpdatedAt).toLocaleTimeString()
          : "Refresh"}
    </button>
  );
}
export function Empty({ children }: { children?: Child }) {
  return (
    <div className="empty">
      <Inbox />
      {children || "No results for this view."}
    </div>
  );
}
export function Code({ value }: { value: unknown }) {
  return <pre>{JSON.stringify(value, null, 2) ?? "—"}</pre>;
}
export function Modal({
  title,
  close,
  children,
}: {
  title: string;
  close: () => void;
  children: Child;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const d = ref.current!;
    d.showModal();
    return () => d.close();
  }, []);
  return (
    <dialog
      ref={ref}
      aria-label={title}
      onCancel={(e) => {
        e.preventDefault();
        close();
      }}
    >
      <div className="between">
        <h2>{title}</h2>
        <button className="bare icon" aria-label="Close" onClick={close}>
          <X />
        </button>
      </div>
      {children}
    </dialog>
  );
}
export function Form({
  submit,
  children,
  label = "Save",
  disabled = false,
}: {
  submit: (data: FormData) => Promise<unknown>;
  children: Child;
  label?: string;
  disabled?: boolean;
}) {
  const a = useAction();
  function send(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    const data = new FormData(e.currentTarget);
    void a.run(() => submit(data));
  }
  return (
    <form className="stack" onSubmit={send}>
      <fieldset disabled={a.busy}>
        {children}
        <ErrorBox error={a.error} />
        <button className="primary" disabled={disabled}>
          {a.busy ? "Working…" : label}
        </button>
      </fieldset>
    </form>
  );
}
export function Action({
  children,
  action,
  confirm,
  disabled,
  className,
}: {
  children: Child;
  action: () => Promise<unknown>;
  confirm?: string;
  disabled?: boolean;
  className?: string;
}) {
  const a = useAction();
  return (
    <>
      <button
        type="button"
        className={className}
        disabled={disabled || a.busy}
        onClick={() => {
          if (!confirm || window.confirm(confirm)) void a.run(action);
        }}
      >
        {a.busy ? "Working…" : children}
      </button>
      <ErrorBox error={a.error} />
    </>
  );
}
export function Choices({ items }: { items: string[] }) {
  return items.map((v) => (
    <option key={v} value={v}>
      {v}
    </option>
  ));
}
export type Filters = Record<string, string[] | string>;
export function Listing<T>({
  path,
  filters = {},
  children,
  poll = 0,
  empty,
  limit = 20,
}: {
  path: string;
  filters?: Filters;
  children: (items: T[]) => Child;
  poll?: number;
  empty?: Child;
  limit?: number;
}) {
  const [values, set] = useState<Record<string, string>>({}),
    [keys, move] = useState<string[]>([]);
  const [query, apply] = useState(values);
  useEffect(() => {
    const id = setTimeout(() => {
      apply(values);
      move([]);
    }, 250);
    return () => clearTimeout(id);
  }, [values]);
  const q = useData<Page<T>>(
    params(path, { ...query, limit: String(limit), cursor: keys.at(-1) }),
    poll,
  );
  return (
    <div className="stack">
      {!!Object.keys(filters).length && (
        <div className="row filters">
          {Object.entries(filters).map(([key, options]) => {
            const props = {
              "aria-label": key.replaceAll("_", " "),
              value: values[key] ?? "",
              onChange: (e: { target: { value: string } }) =>
                set({ ...values, [key]: e.target.value }),
            };
            return typeof options === "string" ? (
              <label key={key}>
                {["from", "to"].includes(key) && key + " UTC"}
                <input
                  {...props}
                  type={key === "search" ? "search" : "text"}
                  placeholder={options}
                />
              </label>
            ) : (
              <select key={key} {...props}>
                <option value="">All · {key.replaceAll("_", " ")}</option>
                <Choices items={options} />
              </select>
            );
          })}
          <Sync q={q} />
        </div>
      )}
      <State q={q} />
      {q.data &&
        (q.data.items.length ? children(q.data.items) : <Empty>{empty}</Empty>)}
      {(!!keys.length || q.data?.has_more) && (
        <div className="row pager">
          <button
            disabled={!keys.length}
            onClick={() => move(keys.slice(0, -1))}
          >
            <ChevronLeft />
            Previous
          </button>
          Page {keys.length + 1}
          <button
            disabled={!q.data?.next_cursor}
            onClick={() => move([...keys, q.data!.next_cursor!])}
          >
            Next
            <ChevronRight />
          </button>
        </div>
      )}
    </div>
  );
}
export function Table({
  heads,
  children,
}: {
  heads: string[];
  children: Child;
}) {
  return (
    <div className="table">
      <table>
        <thead>
          <tr>
            {heads.map((h) => (
              <th key={h}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}
export const field = (data: FormData, key: string) =>
  String(data.get(key) ?? "");
