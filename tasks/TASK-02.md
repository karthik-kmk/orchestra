# TASK-02 — Database and Identity

**Project:** Orchestra  
**Status:** Ready for implementation  
**Depends on:** TASK-01 (implemented, verified and pushed)  
**Next:** TASK-03 — Workflow Management and SDK

## 1. Objective

Implement the complete approved PostgreSQL schema and a working, secure identity layer. By the end of this task, Flyway manages the durable database, service roles enforce ownership, an administrator can provision users and authenticate, and authorized platform services can verify scoped service credentials.

## 2. References

Read AGENTS.md, docs/BRD.md, docs/HLD.md, docs/LLD.md, docs/DATABASE.md, docs/API_CONTRACTS.md and docs/IMPLEMENTATION_PLAN.md. Review the existing TASK-01 code and its actual configuration rather than recreating infrastructure.

The user explicitly changed the local PostgreSQL database/admin username/admin password to postgres/postgres/postgres, with host port 5433 mapped to 5432. This latest decision supersedes any stale orchestra_db reference in older documents. Existing runtime roles and their distinct credentials remain unchanged. The existing database was migrated in place; do not delete existing volumes, data or postgres_original. Local administrator credentials must never be used by runtime services or deployed outside local development. Preserve SeaweedFS and all working TASK-01 health behavior.

## 3. Implementation scope

### Database roles and Flyway migrations

- Extend the idempotent TASK-01 role bootstrap to provision required login roles and ownership exactly as specified in DATABASE.md. Migrator owns DDL; API, Orchestrator, Scheduler and diagnostic roles receive explicitly scoped access. Workers have no database credentials.
- Apply the approved migration sequence to the application database (now postgres). Create all seven application schemas, enum types, tables, defaults, composite organization/run/attempt keys, FK/UQ/CHECK constraints, partial indexes, secondary indexes and grants. Translate the complete logical specification, not just the identity portion.
- Maintain the migration boundaries:

| Migration | Scope |
|---|---|
| V001 | Schemas and role/grant baseline |
| V002 | Identity and authentication |
| V003 | Workflows, drafts, versions and requests |
| V004 | Task registry and workers |
| V005 | Workflow/task execution |
| V006 | Dependencies, attempts, leases, execution history |
| V007 | Schedules and occurrences |
| V008 | Per-service outbox/inbox tables |
| V009 | Artifacts, task logs and audit |
| V010 | Secondary indexes, final grants and diagnostic views |

- Create dependent keys in correct order; resolve exact FK dependencies explicitly. No placeholder migrations. Do not change applied migration checksums or use Flyway clean on the existing database.
- Grant only the table, column, view and sequence privileges listed in DATABASE.md; revoke public CREATE and unnecessary PUBLIC permissions as appropriate. Verify no runtime role owns tables, inherits migrator privileges or can create/alter objects. API may read permitted execution/scheduling data but cannot mutate those tables. Scheduler only needs restricted execution projections. Credential digests and sessions are not visible to other runtime roles.
- Include migration validation, a fresh isolated test-database migration path and a re-run showing no pending/reapplied migrations. Do not reset the user's database to test clean installation.

### N-tier identity implementation

- Reuse the existing services/api/src/orchestra_api structure. Implement identity-specific SQLAlchemy models, asyncpg sessions, repositories, application services, Pydantic schemas, API routes/dependencies and security utilities. No speculative ORM classes for future domains; their DB tables already exist, mappings are added when required by later tasks.
- Flyway exclusively owns database creation and changes. No create_all/drop_all at runtime or in migration substitutes.
- Provide a documented, repeatable, idempotent initial organization/admin provisioning command. No public registration route, hardcoded initial admin password or plaintext secrets in logs. Admin password comes from safe environment/prompt configuration outside committed source.
- Normalize email, use Argon2id password hashes, generic login failure, bounded login rate limiting and appropriate Valkey failure policy. Do not allow disabled users or expired/revoked sessions to authenticate. Never expose password hashes or token digests in public responses.

### Authentication and authorization endpoints

Implement exact contracts from API_CONTRACTS.md. Public prefix /api/v1.

| Method | Route | Expected success |
|---|---|---|
| POST | /auth/login | 200 + access token, refresh/CSRF cookies |
| POST | /auth/refresh | 200 + rotated token/cookies |
| POST | /auth/logout | 204 |
| GET | /auth/me | 200 |
| GET | /users | 200 paginated |
| POST | /users | 201 |
| GET | /users/{id} | 200 |
| PATCH | /users/{id} | 200 |

- Use normal JWT Bearer access tokens in Authorization headers, signed and validated for issuer, audience, expiration, subject, organization and session. Default lifetime 15 minutes. Refresh tokens are opaque, high-entropy, hashed server-side, rotated atomically and revocable. Default session lifetime seven days. Reuse detection revokes the affected session family; ensure revocation commits even when the response is an error. Prevent concurrent rotation from issuing multiple valid successors.
- Use approved HttpOnly refresh-cookie policy, secure HTTPS deployment settings, session-bound CSRF token and Origin checks for cookie-authenticated operations. Bearer-authenticated protected calls do not require CSRF for credential attachment. Restrict CORS appropriately. No access/refresh token in URLs or logs.
- Implement Admin, Developer and Operator authorization via server-side dependencies. Only administrator manages users and service credentials. Derive organization ownership from authenticated identity, not request body. Check current account, role and session authorization for protected operations; reject cross-organization and unauthorized resource access. Prevent disabling/demoting the last active admin using concurrency-safe validation.
- Implement user list filtering, cursor pagination, create/read/update, password update/session revocation and validation using the existing API error and correlation-ID conventions. No arbitrary fields or privilege escalation.
- Write security and admin audit events for login/refresh/logout, denied authorization, role/user changes and credential management. Do not store raw secrets.

### Service credentials and internal authentication

| Method | Route | Owner |
|---|---|---|
| GET | /api/v1/service-credentials | API, Admin |
| POST | /api/v1/service-credentials | API, Admin |
| POST | /api/v1/service-credentials/{id}/revoke | API, Admin |
| POST | /internal/v1/credentials/introspect | API, authenticated platform service |
| GET | /api/v1/audit-logs | API, Admin |

- Generate opaque high-entropy credentials with identifier and secret, store only digests, return token once on creation, support scopes/namespaces, expiration and revocation.
- Distinguish SERVICE and WORKER principals. Enforce allowlisted scopes, no worker self-elevation or user-token reuse. Separate verification from broker credentials and DB roles.
- Implement scoped internal introspection without recursive self-authentication. Verify trusted calling service, do not echo inspected secrets, fail closed on invalid/revoked credentials and unavailable verification. Internal endpoint is not reachable through the public ingress; expose via a restricted internal listener/router/network path as required by HLD/API contracts. Test from both public ingress and a permitted service.
- GET audit logs uses authorized paginated read contract; no modification or deletion API.

### Frontend boundary

Backend first. Preserve the working frontend shell and health display. Full authentication UI and all product pages are TASK-08, not this task. Do not add fake user or workflow data.

Record the user's design preference in repository AGENTS.md frontend rules if absent: a clean, modern, classy, futuristic 2026 SaaS aesthetic, polished light/dark/system themes, restrained color and typography, well-designed dense workflow/monitoring views, clear interaction states and no generic template appearance. This is a style requirement for TASK-08, not a request to build its UI early.

## 4. Out of scope

Workflow CRUD, registered task SDK, worker registration, Kafka business events, dispatch/leases, scheduler behavior, frontend authentication and full UI, performance/fault-injection milestones. The full schema is implemented now, but these services' actual business algorithms belong to later tasks.

## 5. Automated verification

- Run existing Ruff lint/format, strict mypy and pytest; use the verified Docker method if Windows Application Control still blocks native mypy. Preserve frontend checks and smoke suite.
- Run real PostgreSQL integration tests against an isolated test database: all ten migrations apply, Flyway validate passes and re-running migrate is a no-op. Verify existing local database upgrade from TASK-01.
- Test tenant-scoped FK integrity, unique constraints, partial active attempt/lease invariants, schedule occurrence deduplication, message inbox scope and immutability of published contracts under granted permissions.
- Test actual runtime credentials: service-owned table access works; cross-owner writes, password/token digest reads by other roles, DDL/schema creation, migrator role assumption and audit mutation are denied. Test restricted scheduler projections and diagnostic views. Tests must not accidentally run under postgres superuser.
- Test login success/failure, missing/invalid/expired JWT, disabled users, revoked sessions, admin-only endpoints, normalized email conflicts, last-admin protection and cursor validation.
- Test rotating refresh tokens, consumed-token reuse, concurrent refresh, CSRF/Origin rejection, logout, password change revocation and transactional rollback.
- Test service credential creation/introspection, correct scope, forbidden namespace, revocation, expiration and public/internal ingress separation.
- Run Docker Compose config and existing infrastructure smoke test; ensure health regression checks still pass.
- Report actual commands/results. Do not claim concurrency algorithms from future tasks are implemented merely because DB constraints exist.

## 6. Manual verification (Windows PowerShell and DBeaver)

Codex must document the exact commands matching current Compose setup, including Flyway invocation and admin provisioning, without exposing secrets.

### A. Apply migration and inspect schema

From the repository root, use the existing Flyway one-shot service documented in README; for example:

```powershell
docker compose run --rm flyway migrate
docker compose run --rm flyway validate
docker compose run --rm flyway info
docker compose ps
```

If Flyway is configured differently, use its actual verified command. Expected: all V001–V010 applied successfully, ten successful migration entries, no pending migrations. Repeat migrate; no changes.

Connect DBeaver to localhost:5433, database postgres, administrator postgres with local password postgres. Execute:

```sql
SELECT current_database(), current_user;

SELECT schema_name
FROM information_schema.schemata
WHERE schema_name IN
 ('identity','workflow','registry','execution','scheduling','messaging','audit')
ORDER BY schema_name;

SELECT table_schema, count(*) AS table_count
FROM information_schema.tables
WHERE table_schema IN
 ('identity','workflow','registry','execution','scheduling','messaging','audit')
AND table_type = 'BASE TABLE'
GROUP BY table_schema
ORDER BY table_schema;

SELECT schemaname, tablename, tableowner
FROM pg_tables
WHERE schemaname IN
 ('identity','workflow','registry','execution','scheduling','messaging','audit')
ORDER BY schemaname, tablename;
```

Expected: postgres database, all seven application schemas, approved tables and migration ownership. Check Flyway history in its actual configured schema.

### B. Verify restricted runtime role

Create a separate DBeaver connection using orchestra_api and its configured API_PASSWORD (not administrator credentials). Use schema-qualified read/permission queries. A read of authorized identity data succeeds; for example:

```sql
SELECT current_user;
SELECT id, email, role FROM identity.users;
SELECT has_schema_privilege(current_user, 'execution', 'CREATE');
SELECT has_table_privilege(current_user, 'execution.workflow_executions', 'UPDATE');
```

Expected: orchestra_api; authorized SELECT works; both permission checks return false. Check other roles with the documented integration test suite. Do not expose password hashes or modify production-like data for demonstration.

### C. Auth flow

1. Provision the initial organization/admin with the implemented safe bootstrap command.
2. Open http://localhost:8000/docs and call POST /api/v1/auth/login with configured admin email/password.
3. Expected 200, Bearer access token and refresh cookie; use the access token in Swagger authorization to GET /api/v1/auth/me (200).
4. Create a Developer and Operator via admin user endpoint; verify 201, list users without password hashes; duplicate normalized email rejected.
5. Login as Developer, call admin-only GET /api/v1/users; expected 403. GET /auth/me succeeds. Missing/invalid token yields 401.
6. For refresh/logout use the documented PowerShell/HTTP-client example with cookie jar, allowed Origin and X-CSRF-Token; Swagger alone may not be sufficient. Expected rotation succeeds, missing CSRF fails, consumed refresh replay revokes session family, logout prevents refresh. Use disposable test accounts for reuse tests.
7. Create scoped worker/service credential as Admin; verify secret appears once, introspection works only on authorized internal path, revoke and verify it is inactive. Verify audit records, no raw secrets.

### D. Foundation regression

```powershell
curl.exe -i http://localhost:8000/health/live
curl.exe -i http://localhost:8000/health/ready
docker compose ps
docker compose logs --tail 20 api
```

Expected: 200 for health endpoints with healthy dependencies, existing containers healthy, structured logging safe, React shell remains functional. No unrelated volume removal or infrastructure change.

## 7. Acceptance criteria

- [ ] All seven application schemas and approved tables, constraints, indexes and permissions implemented through V001–V010.
- [ ] Flyway clean-install test, existing-database migration, validation and repeat migration pass without data deletion.
- [ ] Migration identity owns objects; service-specific permissions enforce all documented ownership boundaries.
- [ ] Administrator bootstrap is repeatable and secure; identity endpoints match contracts.
- [ ] JWT Bearer access, rotating refresh/session behavior, CSRF checks and server-side RBAC pass.
- [ ] Admin user and scoped service credential management, internal verification and audit logging pass.
- [ ] Tests demonstrate actual database constraints and permissions, not only mocks.
- [ ] TASK-01 checks remain passing; README contains actual migration/identity verification commands.
- [ ] No future-task implementation or premature frontend redesign.

## 8. Codex completion report

Return a concise summary of implemented changes, migration counts, actual automated results, exact manual verification commands, unresolved limitations and any design deviations. Do not commit/push, generate TASK-03 or mark TASK-02 complete before user verification.
