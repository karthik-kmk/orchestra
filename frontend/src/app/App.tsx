import { useState } from "react";
import { Link, NavLink, Routes, Route } from "react-router-dom";
import { AudioLines, LayoutDashboard, Monitor, Moon, Sun } from "lucide-react";
import { Overview } from "../features/dashboard/Overview";

const themes = { Light: Sun, Dark: Moon, System: Monitor };

export function App() {
  const [theme, setTheme] = useState(localStorage.getItem("theme") || "System");
  return (
    <div className="shell" data-theme={theme}>
      <aside>
        <strong>
          <AudioLines size={30} />
          Orchestra
        </strong>
        <nav>
          <NavLink to="/">
            <LayoutDashboard size={18} />
            Overview
          </NavLink>
        </nav>
        <div role="group" aria-label="Appearance">
          {Object.entries(themes).map(([name, Icon]) => (
            <button
              key={name}
              title={name}
              aria-label={name}
              aria-pressed={theme === name}
              onClick={() => {
                setTheme(name);
                localStorage.setItem("theme", name);
              }}
            >
              <Icon size={17} />
            </button>
          ))}
        </div>
      </aside>
      <main>
        <header>
          Workspace <span>Local development</span>
        </header>
        <Routes>
          <Route path="/" element={<Overview />} />
          <Route
            path="*"
            element={
              <section>
                <h1>Page not found</h1>
                <Link to="/">Return to overview</Link>
              </section>
            }
          />
        </Routes>
      </main>
    </div>
  );
}
