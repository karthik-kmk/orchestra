import { useState } from "react";
import { Eye, EyeOff, ArrowRight, AudioLines } from "lucide-react";
import { signIn, useAction, type S } from "../../lib/api";
export function Brand() {
  return (
    <div className="brand">
      <span>
        <AudioLines />
      </span>
      <b>Orchestra</b>
    </div>
  );
}
export function Login({ enter }: { enter: (u: S["User"]) => void }) {
  const [show, set] = useState(false),
    a = useAction();
  return (
    <main className="login">
      <form
        className="stack"
        onSubmit={(e) => {
          e.preventDefault();
          const f = new FormData(e.currentTarget);
          void a.run(async () =>
            enter(
              await signIn(String(f.get("email")), String(f.get("password"))),
            ),
          );
        }}
      >
        <Brand />
        <div>
          <h1>Sign in</h1>
          <p>Access your workflow workspace.</p>
        </div>
        <label>
          Email address
          <input
            type="email"
            name="email"
            autoComplete="username"
            placeholder="you@company.com"
            required
          />
        </label>
        <label>
          Password
          <span className="password">
            <input
              name="password"
              type={show ? "text" : "password"}
              autoComplete="current-password"
              required
              maxLength={256}
            />
            <button
              type="button"
              className="icon bare"
              aria-label={show ? "Hide password" : "Show password"}
              onClick={() => set(!show)}
            >
              {show ? <EyeOff /> : <Eye />}
            </button>
          </span>
        </label>
        {a.error && (
          <div role="alert">
            Unable to sign in. Check your credentials and connection.
          </div>
        )}
        <button className="primary" disabled={a.busy}>
          {a.busy ? "Signing in…" : "Sign in"}
          <ArrowRight />
        </button>
        <small>Need access? Contact your Orchestra administrator.</small>
      </form>
    </main>
  );
}
