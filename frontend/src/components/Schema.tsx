import { useState, useMemo, useEffect } from "react";
import {
  dict,
  object,
  resolve,
  reference,
  validation,
  initial,
  type Ref,
} from "../lib/schema";
import type { Obj } from "../lib/api";
export function Json({
  label,
  value,
  set,
  objectOnly = false,
}: {
  label: string;
  value: unknown;
  set: (v: unknown) => void;
  objectOnly?: boolean;
}) {
  const [text, edit] = useState<string>(),
    [error, fail] = useState("");
  const content = JSON.stringify(value, null, 2) ?? "";
  return (
    <label>
      {label}
      <textarea
        className="json"
        aria-invalid={!!error}
        value={text ?? content}
        onChange={(e) => {
          const v = e.target.value;
          edit(v);
          try {
            const next: unknown = JSON.parse(v);
            if (objectOnly && !object(next)) throw Error();
            set(next);
            fail("");
            e.target.setCustomValidity("");
          } catch {
            const msg = objectOnly ? "Enter a JSON object" : "Enter valid JSON";
            fail(msg);
            e.target.setCustomValidity(msg);
          }
        }}
        onBlur={() => {
          if (!error) edit(undefined);
        }}
      />
      {error && <span role="alert">{error} · last valid value retained</span>}
    </label>
  );
}
type Props = { schema: Obj; value: Obj; set: (x: Obj) => void; refs?: Ref[] };
export function Schema({ schema, value, set, refs }: Props) {
  const [raw, toggle] = useState(false);
  const check = useMemo(() => validation(schema, value), [schema, value]);
  const props = dict(schema.properties);
  return (
    <div className="stack schema">
      <div className="between">
        <strong>{refs ? "Inputs" : "Parameters"}</strong>
        <button type="button" onClick={() => toggle(!raw)}>
          {raw ? "Form" : "Edit JSON"}
        </button>
      </div>
      {raw ||
      (!Object.keys(props).length &&
        schema.additionalProperties !== false &&
        !!Object.keys(value).length) ? (
        <Json
          label="JSON object"
          value={value}
          objectOnly
          set={(v) => set(dict(v))}
        />
      ) : Object.keys(props).length ? (
        <Fields
          root={schema}
          s={schema}
          value={value}
          set={set}
          refs={refs}
          depth={0}
        />
      ) : (
        <small>No declared fields</small>
      )}
      {check && (
        <small className="warn">
          {refs && JSON.stringify(value).includes("${")
            ? "References checked on Validate"
            : check}
        </small>
      )}
    </div>
  );
}
type Base = { root: Obj; s: Obj; refs?: Ref[]; depth: number };
function Fields({
  root,
  s,
  refs,
  depth,
  value,
  set,
}: Base & { value: Obj; set: (v: Obj) => void }) {
  return (
    <>
      {Object.entries(dict(s.properties)).map(([key, f]) => (
        <Field
          key={key}
          root={root}
          s={dict(f)}
          name={key}
          refs={refs}
          depth={depth + 1}
          required={Array.isArray(s.required) && s.required.includes(key)}
          value={Object.hasOwn(value, key) ? value[key] : undefined}
          set={(v) => {
            const copy = { ...value, [key]: v };
            if (v === undefined) delete copy[key];
            set(copy);
          }}
        />
      ))}
    </>
  );
}
function Field({
  root,
  s: source,
  name,
  value,
  set,
  refs,
  depth,
  required,
}: Base & {
  name: string;
  value: unknown;
  set: (v: unknown) => void;
  required: boolean;
}) {
  const s = resolve(root, source),
    type = String(s.type || "JSON");
  const [mode, change] = useState(reference(value) ? "Reference" : "Literal");
  const [saved, keep] = useState<unknown>();
  useEffect(() => {
    if (reference(value)) change("Reference");
  }, [value]);
  const wrapped =
    !!refs &&
    object(value) &&
    Object.keys(value).length === 1 &&
    "literal" in value;
  const v = wrapped ? value.literal : value;
  function update(x: unknown) {
    set(
      refs &&
        ((typeof x === "string" && x.includes("${")) ||
          (object(x) && Object.keys(x).length === 1 && "literal" in x))
        ? { literal: x }
        : x,
    );
  }
  const num = type === "number" || type === "integer";
  const control =
    mode === "Reference" && refs ? (
      <select
        aria-label={name + " source"}
        value={reference(value) ? String(value) : ""}
        onChange={(e) => set(e.target.value || undefined)}
      >
        <option value="">Select upstream value</option>
        {reference(value) && !refs.some((r) => r.path === value) && (
          <option value={String(value)}>Unavailable · {String(value)}</option>
        )}
        {refs.map((r) => (
          <option key={r.path} value={r.path}>
            {r.path} · {r.type}
          </option>
        ))}
      </select>
    ) : v === null ? (
      <button type="button" onClick={() => set(undefined)}>
        Null · clear
      </button>
    ) : Array.isArray(s.enum) ? (
      <select
        aria-label={name}
        value={JSON.stringify(v) ?? ""}
        onChange={(e) =>
          update(e.target.value ? JSON.parse(e.target.value) : undefined)
        }
      >
        <option value="">Choose…</option>
        {s.enum.map((x) => (
          <option key={JSON.stringify(x)} value={JSON.stringify(x)}>
            {String(x)}
          </option>
        ))}
      </select>
    ) : depth > 9 ? (
      <Json label={name} value={v} set={update} />
    ) : type === "object" && Object.keys(dict(s.properties)).length ? (
      <Fields
        root={root}
        depth={depth}
        refs={refs}
        s={s}
        value={dict(v)}
        set={update}
      />
    ) : type === "array" && object(s.items) ? (
      <div className="stack">
        {(Array.isArray(v) ? v : []).map((x, i, arr) => (
          <div key={i}>
            <Field
              name={name + " " + (i + 1)}
              root={root}
              s={dict(s.items)}
              refs={refs}
              depth={depth + 1}
              value={x}
              set={(a) => update(arr.map((b, j) => (j === i ? a : b)))}
              required
            />
            <button
              type="button"
              onClick={() => update(arr.filter((_, j) => i !== j))}
            >
              Remove item
            </button>
          </div>
        ))}
        <button
          type="button"
          onClick={() =>
            update([
              ...(Array.isArray(v) ? v : []),
              initial(root, dict(s.items)),
            ])
          }
        >
          Add {name} item
        </button>
      </div>
    ) : type === "boolean" ? (
      <select
        aria-label={name}
        value={String(v ?? "")}
        onChange={(e) =>
          update(e.target.value === "" ? undefined : e.target.value === "true")
        }
      >
        <option value="">Unset</option>
        <option>true</option>
        <option>false</option>
      </select>
    ) : num || type === "string" ? (
      <input
        aria-label={name}
        placeholder={String(source.default ?? s.format ?? type)}
        type={
          num
            ? "number"
            : s.format === "email"
              ? "email"
              : s.format === "date"
                ? "date"
                : "text"
        }
        min={typeof s.minimum === "number" ? s.minimum : undefined}
        max={typeof s.maximum === "number" ? s.maximum : undefined}
        step={type === "integer" ? 1 : "any"}
        value={String(v ?? "")}
        onChange={(e) =>
          update(
            num
              ? e.target.value === ""
                ? undefined
                : e.target.valueAsNumber
              : e.target.value,
          )
        }
      />
    ) : (
      <Json label={name + " JSON"} value={v} set={update} />
    );
  return (
    <div className="field">
      <div className="between">
        <b>
          {name}
          {required ? " *" : ""}
        </b>
        <small>{type}</small>
      </div>
      {refs && (
        <select
          aria-label={name + " mapping"}
          value={mode}
          onChange={(e) => {
            keep(value);
            set(saved);
            change(e.target.value);
          }}
        >
          <option>Literal</option>
          <option>Reference</option>
        </select>
      )}
      {control}
      {typeof source.description === "string" && (
        <small>{source.description}</small>
      )}
      <div className="row">
        {!required && value !== undefined && (
          <button type="button" className="tiny" onClick={() => set(undefined)}>
            Unset
          </button>
        )}
        {!!s.nullable && (
          <button
            type="button"
            className="tiny"
            onClick={() => {
              change("Literal");
              set(null);
            }}
          >
            Set null
          </button>
        )}
      </div>
    </div>
  );
}
