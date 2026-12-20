import { it, expect, vi, afterEach } from "vitest";
import { render, screen, fireEvent, cleanup } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";
import { App } from "./App";

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  localStorage.clear();
});

it("routes back to live readiness and switches appearance", async () => {
  vi.stubGlobal(
    "fetch",
    vi
      .fn()
      .mockResolvedValue({
        json: async () => ({
          status: "ok",
          dependencies: {
            postgres: "ok",
            kafka: "ok",
            valkey: "ok",
            storage: "ok",
          },
        }),
      }),
  );
  render(
    <MemoryRouter initialEntries={["/unknown"]}>
      <App />
    </MemoryRouter>,
  );
  expect(screen.getByText("Page not found")).toBeTruthy();
  fireEvent.click(screen.getByText("Return to overview"));
  expect(await screen.findByText("Ready")).toBeTruthy();
  expect(screen.getAllByText("Connected")).toHaveLength(4);
  for (const name of ["Dark", "Light", "System"]) {
    fireEvent.click(screen.getByTitle(name));
    expect(document.querySelector(".shell")?.getAttribute("data-theme")).toBe(
      name,
    );
  }
});
