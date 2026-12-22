# TASK-08 — Frontend Application

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-07 (automated acceptance reviewed and approved)  
**Next:** TASK-09 — Observability and Integration

## 1. Objective

Turn Orchestra into a complete, polished, self-hosted developer platform. A user must be able to register/discover tasks, visually build and publish workflows, execute them, monitor real results and retries, schedule runs, manage workers and administer access without constructing REST requests manually.

**Design quality is a primary acceptance requirement.** Build an original, premium, clean, classy, futuristic 2026 SaaS interface, not a generic dashboard template. Make the distributed systems behavior visible and understandable. The workflow editor and execution detail are the flagship experiences.

All product data must come from the real Control Plane API. No mock-backed production pages, fabricated metrics or dead controls.

## 2. Design authority and baseline

Read AGENTS.md, docs/BRD.md, docs/HLD.md, docs/LLD.md, docs/DATABASE.md, docs/API_CONTRACTS.md and docs/IMPLEMENTATION_PLAN.md TASK-08. Inspect the existing React/TypeScript/Vite shell, package manager/lockfile, API OpenAPI schema, frontend naming/layout, and current Docker/CI conventions. Confirm exact implemented endpoints and response fields before binding them. Preserve locked design and resolve conflicts explicitly.

Verified TASK-01–07 baseline includes identity/RBAC, versioned SDK registry, workflow DAG publication, durable execution, real workers, retries/lease recovery, artifacts/logs, scheduler leadership and schedule CRUD. TASK-07 reports 71 Python tests, strict mypy on 101 files, migrations V001–V013, two Scheduler replicas and real scheduled workflows.

Retain the current backend, databases and volumes. No gratuitous backend refactor, new orchestration logic, simulated data, external AI or paid dependencies. Keep service-specific scoped credentials and local PostgreSQL administrator setup. Manual testing by the user remains deferred to TASK-10.

TASK-08 includes real API integration and bounded snapshot polling. Full authenticated SSE, metrics/Grafana, traces/Jaeger, distributed demo profile and comprehensive end-to-end integration remain TASK-09. Production hardening and final user manual verification remain TASK-10.

## 3. Frontend architecture

Keep the HLD-approved React, TypeScript, Vite and React Flow stack. Use the existing frontend directory and tooling. Add only necessary maintained, openly licensed dependencies (e.g. query/cache management, accessible UI primitives, schema validation, icons, graph layout) where current packages are insufficient. Pin and lock dependencies; no mandatory CDN or commercial UI kits. Use a single coherent implementation approach.

Use a feature-based structure compatible with existing project conventions. Indicative organization (adapt existing folders rather than duplicate them):

```text
frontend/src/
  app/                 # providers, router, application bootstrap
  components/
    ui/                # reusable primitive controls, states and dialogs
    layout/            # shell, navigation, page/section layouts
  features/
    auth/
    overview/
    workflows/         # management, versions, editor, validation
    task-library/      # discovery + version/schema views
    executions/        # history, DAG, timeline, attempts, logs/artifacts
    schedules/
    workers/
    administration/    # users, service credentials, audit
  lib/
    api/               # typed transport, contract/error helpers
    auth/              # session/refresh coordination
    query/             # keys, invalidation, polling policies
    schemas/           # shared schema form/validation/ref helpers
    formatting/        # dates, durations, states, identifiers
  styles/              # tokens, responsive/type/theme foundations
  types/               # API/shared domain types if not colocated
```

Keep page composition, domain hooks/services and shared primitives separate. Avoid god components, duplicated API fetch logic, global untyped state and uncontrolled casts. Use typed contracts from existing OpenAPI/shared definitions or checked-in reproducibly generated types (do not require a live service for every production build). Keep BIGINT IDs/revisions/fences as strings; do not coerce to JavaScript Number. Use strict TypeScript, stable query keys, request cancellation and feature-level errors. Preserve draft state across ordinary refetches; clear protected cache on session change. Do not leak protected data into logs, browser storage or unrelated users' query caches.

## 4. Visual design system — mandatory

Create a distinct product identity for **Orchestra** with a consistent, restrained design language. The following is a proposed art direction within the approved modern SaaS preference; fine-tune exact tokens for contrast and real content rather than copy an existing proprietary product.

### 4.1 Look and feel

- Elegant dark-first developer workspace, with equally polished light and system themes. Persist only non-sensitive preferences like theme and sidebar collapse. Respect OS changes when System selected and avoid theme flash.
- Dark palette: near-black navy/graphite surfaces (#0B1018, #111824, #182231), subtle cool borders (#263244), near-white primary text, legible slate secondary text. Light: soft off-white canvas (#F6F8FB), white surface panels, dark ink (#172235), cool-gray borders. Primary accent electric indigo/periwinkle (e.g. #6967ED), with subtle cyan accents for active execution/graph signals where appropriate. Choose accessible foreground/background combinations; do not use raw token hues where contrast fails.
- Use one clean geometric sans or system fallback for UI; readable monospace for code, IDs, timestamps and logs. Locally bundle any permissively licensed fonts; no network font requirement. Heading hierarchy, restrained weights, consistent 4/8px spacing scale, 8–12px corner radii, subtle elevation, deliberate density.
- Use meaningful semantic colors for queued, running, retrying, succeeded, failed, cancelled, skipped, unknown/offline. Always combine color with text/icon. Keep consistent across tables, graphs, timeline, badges and legends.
- Real product content over decoration: no stock imagery, fake terminal wallpaper, excessive gradients, neon glows, glass blur, oversized hero cards, decorative numbering, redundant headings or filler marketing copy. Use precise icons, tasteful 120–200ms transitions and purposeful microinteractions; respect reduced motion.

### 4.2 Application shell and responsive layouts

Desktop: compact fixed/collapsible left navigation (approximately 232–248px expanded; 60–72px collapsed), clear Orchestra wordmark and unobtrusive original brand mark or typographic treatment. Primary navigation: Overview, Workflows, Task Library, Executions, Schedules, Workers. Admin-only section: Users, Service Credentials, Audit Logs. Settings/theme and profile/logout in appropriate shell controls. Show active route, accessible tooltips for collapsed icons and logical breadcrumb/back navigation. Avoid empty secondary nav items.

Main workspace: page title and real context, one obvious primary action, aligned filters/search, content panels/tables with clear hierarchy and detail links. Use full usable width for dense tables and graph screens rather than narrow centered marketing layouts. Keep graph toolbars and side panels legible. Desktop editor: task browser left, graph center, inspector right; collapse panels independently. Execution detail: graph + task detail panel, execution metadata and timeline/log tabs.

Tablet/mobile: responsive nav drawer, stack panels, adapt filters, scroll only the contained tables/graph, retain access to critical actions. At small widths allow an explicitly usable simplified graph/list navigation and inspector sheet; do not hide features or force whole-page horizontal scroll. Verify 1440px, 1024px, 390px viewports in both themes; dense content, long names and IDs must not clip controls. Editor should be optimized for desktop without making smaller screens unusable.

### 4.3 Interaction and accessibility

Create consistent Buttons, Inputs, Select, Tabs, Table, status chips, dialogs, toasts, skeletons, empty/error/permission-denied states, inline field error messages and confirmation patterns. Use semantic HTML, keyboard navigation, visible focus, dialog focus trapping/restoration, accessible labels and WCAG AA contrast targets. Provide accessible alternative to graph-only interactions. Use concise user-facing error copy with optional request ID for debugging. Do not rely on hover alone. Destructive or consequential actions require scoped confirmations, especially archive, cancel, drain, revoke, deactivate and publish where applicable. Disable duplicate submissions while pending, differentiate accepted vs completed, show retry/reload options on recoverable errors.

Each page and critical dialog must receive visual attention. Codex must capture and inspect actual browser screenshots for both themes and key responsive widths, fix layout bugs and verify after final changes. Screenshot evidence belongs in an appropriate test/report artifact directory (not committed bulky browser captures or real secrets). Do not claim visual review if browser tooling unavailable; report blocker.

## 5. Functional implementation

### 5.1 Identity and session management

Use existing JWT Bearer access tokens and rotating refresh cookie/CSRF contract; do not replace or weaken authentication for UI convenience.

- Branded login with email/password, show/hide password, validation, pending submit, generic authentication error and accessible keyboard behavior. No public signup or hardcoded admin credentials.
- Use in-memory access token (no localStorage, sessionStorage or URL). Use approved cookie transport and X-CSRF-Token on refresh/logout, configured credentials/CORS and Origin handling; read only existing permitted CSRF cookie. Do not store refresh token in JS. Use exact actual cookie names and paths. Never log tokens/passwords.
- Bootstrap session on reload with refresh; show safe loading state before deciding protected route. Single-flight refresh across concurrent calls and coordinate rotation across tabs where necessary using safe cross-tab synchronization (no tokens in persistent storage/broadcast). Avoid refresh loops: one eligible replay after successful refresh only; handle expired/revoked sessions, transport failure and unsafe/nonreplayable operations correctly. Preserve required idempotency keys and ETags when retrying.
- Logout revokes session and clears sensitive state and caches; handle failed logout honestly rather than claiming server revocation. Synchronize session invalidation across tabs. Protect deep links, redirect back safely after login, avoid open redirects. Fetch /auth/me according to contract and respect current permissions.
- UI permissions match ADMIN/DEVELOPER/OPERATOR matrix. All read workflows/tasks/schedules/workers/executions; admin/developer edit/import/publish workflows and manage schedules; all may submit/rerun/cancel authorized execution; admin/operator drain workers; admin-only users/credentials/audit. Export available to all authorized roles. Hide or explain unavailable actions and protect direct routes; backend authorization remains authoritative. Handle 401/403 with appropriate behavior, never assume hidden button enforces security.

### 5.2 Overview

Use GET /overview actual counts (workflows, active executions, healthy workers, recent succeeded/failed, as_of and window). Show compact metrics, recent execution table with links, recent operational state from approved APIs, quick actions permitted by RBAC and clear status/refresh indicator. Use the existing real infrastructure health endpoint as appropriate. Empty installation shows truthful zero counts and onboarding actions, not seeded dashboard examples.

Do not invent throughput, system latency, uptime or success-rate graphs from incomplete pages. Detailed time-series monitoring is TASK-09. If the approved overview route remains missing in repository, implement the minimal locked bounded query contract through the existing backend layers and verify it; do not expand API scope.

### 5.3 Task Library and dynamic schema-driven forms

Build task definition list/search/filter (builtin/custom, availability); definition/version detail with description, exact semantic version, execution mode, online compatible worker count, fingerprint (copy), default settings, input/output schema inspection and actual capabilities where available. Show offline tasks as discoverable with appropriate warning, not nonexistent. No source upload or editor for Python logic; SDK-decorated Python callables are independently deployed and registered.

Build reusable schema-driven form engine used for editor task inputs, workflow parameters/run forms and schedule inputs:
- Generate controls from server-provided JSON Schema, not hardcoded names or demo-only task schemas. Support object/nested fields, strings, numbers/integers, booleans, nullability, enums, arrays, optional vs required, defaults, bounds, patterns, common formats, local references and schema composition as needed by SDK Pydantic output. Preserve exact JSON types; distinguish absent, null, false, zero, and empty values. Resolve references safely with bounded recursion/depth; do not fetch arbitrary external schema URLs.
- Provide meaningful labels/descriptions, validation and error path mapping. Offer a clearly labelled typed JSON editor fallback for legitimate schema constructs not expressible through a visual control, with syntax and schema validation. Do not silently discard unknown fields or coerce references as literal values. Server validates authoritatively; client validation supports UX and must not prevent valid schemas through incorrect assumptions.
- For task input mappings, provide Literal / Reference selection per compatible field or object. Build workflow parameter references and upstream task output references from current graph and schema, with full-output selection and structural nested paths. Serialize exact locked reference syntax (including literal wrapper escaping). Show type hints and unknown compatibility honestly; reject obvious cross-graph/downstream refs. Never evaluate user-supplied code. Preserve references/defaults when toggling or importing, and display validation warnings appropriately.
- Exact registered version changes must be explicit; warn when existing input changes become incompatible, never silently substitute latest.

### 5.4 Workflow management and visual DAG editor

Implement real list/search/filter, create, metadata edit, clone current draft or chosen immutable version, archive, validate, import/export JSON/YAML, version history and read-only version detail. Use exact workflow contract and actual paginated endpoints. Import creates draft only; safe size checks before upload, server parser authoritative. Export uses authenticated file download and sanitized filename. No public raw storage links.

Flagship editor using React Flow:
- Desktop top bar: breadcrumb/workflow name, draft/published status and revision, save status, Validate, Publish, Run (published version only) and secondary actions. Distinguish draft from pinned version. Operator opens read-only view and can execute/export authorized published versions.
- Searchable task palette grouped by built-in/custom, version information and availability; add task via drag/drop and keyboard/click alternative. Create unique node IDs, preserve task type/version; graph canvas with subtle dot grid, zoom/fit/pan controls, minimap if useful and optional deterministic auto-layout. Persist positions in editor_layout, independent of canonical execution semantics.
- Custom compact nodes: task name/node ID, exact version, useful task icon, connection handles, configuration/validation status, offline hint if relevant. Edges directional and distinguish conditional edges without relying on color. Support selection, multi-node movement where useful, connection/disconnection, rename/delete with safe propagation checks. Removing/renaming a node must reconcile or surface invalid input references and conditions, never silently leave executable phantom references.
- Right inspector: selected node ID/task type/version; schema-driven inputs; workflow/upstream bindings; dependency list and node/edge condition controls using allowed restricted AST; priority, timeout, max_attempts, initial/max delay, exponential backoff and jitter controls with authoritative defaults. Workflow-level parameters_schema configuration (visual field builder for common shapes plus validated JSON editor for advanced JSON Schema). Include optional condition/conditional edge editing with operators and typed operands from locked contract, no raw expression evaluation.
- Canvas connects depends_on and conditional edge mapping according to canonical WorkflowDefinition. Prevent obvious self-edge/duplicate/cycle locally; allow incomplete structural drafts where contract permits. Server validation errors/warnings map to node/field or edge and offer click-to-focus, do not conflate offline warning with publish-blocking validation.
- Preserve draft edits and layout with explicit Save and unsaved-changes indicators/navigation protection. If autosave included, debounce and serialize; do not race saves/publish. Send If-Match from draft ETag, store new ETag after each success, publish saved current draft revision. Missing/stale ETag handled safely: keep local changes and offer reload or explicit comparison/reapply, never silently overwrite server draft. Publication increments draft revision; refetch draft/version list. Render immutable published versions read-only with correct historical graph and layout.
- Add workflow run dialog: choose published version and schema-driven parameters. POST execution using a stable unique Idempotency-Key for each logical submission (reuse for ambiguous retry, new one for intentional new run). Navigate to returned execution ID on 202 and display pending initialization truthfully.

### 5.5 Executions and operational inspection

Execution history supports approved filters (workflow/version, status, trigger type, date range), stable cursor pagination, real counts/status and timestamps, clear link to selected detail. Show requested/accepted vs initialized runs, pending state and terminal outcomes. Rerun via approved endpoint with preserved/replacement inputs per contract and idempotency key; cancel via approved endpoint with optional reason and confirmation; show cancellation requested, not instant cancelled.

Flagship execution detail:
- Header: execution ID/name, pinned version, trigger (manual/API/schedule), current status, timestamps/duration if supported, counts, cancellation/rerun actions based on state and authorization. Never calculate missing timestamps as zero.
- Read-only React Flow DAG from immutable workflow version, overlays current task states by node ID; graceful pending/no-task state, conditional skipped branches, retry-wait and failure styling, selected-node link to details. Display real worker assignment only where attempt data provides it. Avoid deriving version from latest draft.
- Task detail: resolved inputs, output (safe formatted JSON), status, attempt count/max, next_retry_at, error classification/reason, timestamps and state version. Attempts table or timeline with actual claim/deadline/completed timestamps, dispatch generation, attempt number (unclaimed may be null), worker session, status LOST/TIMED_OUT/SUPERSEDED etc., and errors. Do not present private fencing/lease values that API does not expose; never widen contract merely for display.
- Execution event timeline from durable paginated events. Sort per API cursor contract, not assumed sequence allocation/commit order. Show meaningful previous/new state and reasons; avoid duplicating derived lifecycle rows. Provide typed state legends and retry countdown as presentation only (server remains authority).
- Attempt logs: authenticated pagination/sequence_after and level filter, readable mono viewer with timestamps, text selection/copy, expand attributes and controlled follow/auto-scroll; search only loaded records unless server provides search. Escape text, never dangerously inject user log HTML. State logs may be partial; do not promise completeness. Show no logs/permission/server error distinctly.
- Artifact references: show accepted output metadata (type, size, checksum, ID), authenticated download through API with correct safe filename and errors. Handle content streaming or bounded Blob/object URL cleanup; avoid arbitrary URLs, large memory spikes and secret-bearing query params. Stale/orphan/forbidden resources remain denied. No external side-effect rollback claims.
- Snapshot refresh now: bounded polling of execution/tasks/events/selected attempt logs as appropriate, refresh on focus and explicit refresh, pause/backoff appropriately when hidden/terminal/error, cancel obsolete requests on navigation, prevent overlapping refresh and stale response regressions. Preserve selection/scroll across updates and show last successful refresh/stale data. Do not create a fake Live/SSE indicator. Structure polling/query invalidation to integrate SSE in TASK-09.

### 5.6 Schedules

Build list/filter/status, create/edit detail, archive, enable/disable and paginated occurrence history. Use ONCE/CRON only, workflow and exact published version selector, dynamic workflow parameter forms, timezone selection (IANA zone, UTC default), offset-aware one-time time input and unambiguous UTC/local preview. For CRON provide five-field guidance/presets with editable expression, reject unsupported formats. Show upcoming occurrence only when based on actual server cursor or clearly labelled client preview; handle DST accurately or defer preview to returned schedule.

Configure ALLOW/SKIP/QUEUE and SKIP/LATEST/CATCH_UP, max catch-up with actual validated bounds; concise help explaining active-but-uninitialized and missed-run implications. Use stable client UUID on create/retry, If-Match on patch/archive, stale conflict treatment matching editor. Show next run/last scheduled, revision, enabled/archive state. Occurrence rows distinguish QUEUED/ACCEPTED/SKIPPED and reason; link preallocated execution ID only where authorized/meaningful, handle accepted but pending execution, preserve historical snapshot/version. Do not label accepted occurrence as succeeded. Read-only role restriction.

### 5.7 Workers

Search/filter worker fleet by status/capability, show STARTING/ONLINE/DRAINING/OFFLINE, concurrency limit, active tasks (advisory), last heartbeat/expiry, selected session, task capability exact versions and route identifier. Worker detail and capability table link to task library. Use server status, not independently inferred healthy flag. Refresh controlled; make offline/draining distinctions clear. Drain action only for admin/operator, explain no new work and existing owned work may finish, confirmation, server result and invalidate queries. No unsupported start/kill/scaling controls; scaling/deployment through documented Docker/SDK commands. Include actionable empty-state registration guidance using README and actual SDK convention, without exposing credentials.

### 5.8 Administration

Admin-only:
- Users list/search/filter role/active, create user with exact fields, password policy feedback, edit display name/role/active/password where allowed; no password echo in data grids. Prevent accidental deactivation; handle last-admin conflict using authoritative error. Do not build signup or role expansion outside contract.
- Service Credentials list/filter with principal type, scopes/namespaces, expiry/revocation/last-use, create with schema/policy scope selection and validation, revoke confirmation. Secret token shown **only once** in creation result with copy action and warning; never persist/query-cache token, no later reveal or logs. No Kafka admin credentials or internal token exposed. Use known scopes and allowed principal types from actual contract/config.
- Audit logs paginated with approved filters, actor/action/resource/outcome/correlation ID/timestamp, expandable redacted details. No editing audit records. Safe empty/error state.

Profile menu shows authenticated user, current role, theme and logout; avoid adding unsupported profile mutation endpoints.

## 6. API correctness and cross-cutting constraints

Use /api/v1 and public health endpoints only, no browser calls to private service listeners or direct PostgreSQL/Kafka/storage. Preserve backend auth and CORS. Support status codes and problem details, field-specific errors, request IDs, cursor pagination, authorized downloads, If-Match and Idempotency-Key. Handle 409/412/422/428/429/503 and network timeouts appropriately; respect Retry-After and avoid retry storms. Mutation requests must not be blindly replayed when outcome ambiguous. Define query invalidation per successful mutation; ensure selected snapshots and lists reconcile. Do not expose secrets or internal infra credentials in Vite env variables. Do not fabricate unavailable backend fields. If a locked endpoint is missing or incorrect, implement only minimal contract-conforming integration fix with regression test; document it. Prefer no migration, never modify V001–V013.

## 7. Automated verification and visual quality

Add meaningful Vitest unit/component tests (including DOM/render interaction using existing testing stack); use test doubles only inside tests. CI tests must be reproducible, not depend on external services for normal unit suite. Use Playwright/browser automation for focused real UI smoke and visual checks in isolated local stack where feasible; full multi-broker/demo/SSE E2E suite is TASK-09. Do not require user manual testing now.

| Scenario | Required evidence |
|---|---|
| Authentication | Login, refresh concurrency, session bootstrap, logout, protected routes, expired/revoked authorization, per-role route/actions, failed requests, no persistent tokens. |
| Real workflow authoring | Fresh custom SDK tasks become visible from registry; visual create/connect/parameter/reference/conditional configuration, save/validate/publish, run actual published DAG. Actual expected statistics output 55/10/5.5 or documented equivalent. No REST authoring shortcut for core tested UI flow. |
| Schema-driven rendering | Novel registered schema with nested fields/array/enum/optional/defaults and reference fields without new task-specific UI code; valid typed values and errors; advanced schema fallback. |
| Editor integrity | Save/reload layout, cycles, edge/node removal, draft vs immutable version, conflicting ETag retains local edits, import/export JSON/YAML roundtrip and field validation. |
| Execution monitoring | Actual pending-to-terminal snapshot updates, retries/history, attempts/logs/artifact download, cancellation/rerun, selected graph node maps to real tasks; stale/poll errors handled. |
| Scheduling | Real create ONCE/CRON and policy fields, preview/cursor/history, edit with ETag, disable/archive and accepted occurrence link; operator cannot mutate. |
| Worker and admin | Real capability/status, authorized drain, user list/create/update, one-time service credential creation/revoke and audit entries; role denial. Use disposable accounts/workers. |
| Visual states | Login, overview, workflow editor, execution detail and schedules/worker/admin pages inspected at desktop; mobile/tablet core routes, both themes, loading/empty/error/disabled states, keyboard/focus and long content. No whole-page overflow, clipping or unreadable dark theme. |

Run existing frontend lint, strict typecheck, Vitest, production build and dependency audit (report actual result and unresolved vulnerabilities). Add focused automated accessibility checks for core UI and keyboard interactions. Run backend Ruff/mypy/pytest, integration suite including TASK-07 recovery, Compose smoke, Flyway validate and git diff --check so any API changes preserve verified functionality. Use existing approved Docker fallback for Windows mypy. Maintain CI and lockfile. Clean isolated resources and redact screenshots/log data. Report actual browser-test coverage and measured viewports; if any tool/environment blocks verification, do not claim all passed.

## 8. Documentation and acceptance criteria

Update README with frontend architecture, startup URL/commands, login/bootstrap instructions, roles, task registration and visual workflow authoring walkthrough, execution monitoring/outputs/logs/artifacts, schedules/workers/admin operations, theme/settings and actual test commands. Document schema support/fallback, polling intervals and SSE deferred boundary, known limitations, any added libraries/licensing and design token choices. Store reproducible screenshots/test evidence according to repo conventions (avoid credentials). All manual checks reserved for TASK-10.

- [ ] Cohesive premium, original SaaS UI with dark/light/system themes, consistent navigation, typography, spacing, accessible responsive layouts and actual visual verification.
- [ ] Secure login/session/refresh/logout and full role-aware protected routes/actions with no persisted access tokens or leaked secrets.
- [ ] Real overview and task registry, reusable typed schema forms for newly registered tasks, no hardcoded custom task configuration.
- [ ] Complete visual DAG editor with conditions, dependencies, input references, retries/timeouts, versioned draft/save/validation/publication, clone/archive and JSON/YAML import/export with safe conflicts.
- [ ] Real execution submit/rerun/cancel, immutable run graph, snapshot polling, attempt history, logs and authorized artifact retrieval.
- [ ] Complete schedule CRUD/occurrences, worker capabilities/drain, users/service credentials/audit, correct permissions and error/loading/empty states.
- [ ] Real UI workflow smoke and frontend unit/component/type/lint/build checks plus relevant backend regression pass; visual and responsive evidence captured.
- [ ] README, limitations and deferred manual checks documented; no fabricated data or future milestone work.

## 9. Completion report and boundaries

Return concise implementation summary by feature, actual test counts, real browser workflow result and execution ID, role/security evidence, UI visual screenshots or verified screenshot paths (dark/light editor, overview, execution page, responsive view), technical/design decisions, backend changes/migrations if any, and remaining limitations or unmet criteria.

Do not implement TASK-09 SSE, Prometheus/Grafana, tracing, full distributed demo profile or TASK-10 release/hardening. Do not start another task, commit/push or claim user manual verification. Await review of automated summary. If usage limits interrupt, resume from current working tree without resetting or unnecessarily repeating verified work; never skip acceptance criteria.
