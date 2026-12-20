set -eu
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
\getenv db POSTGRES_DB
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
\getenv password MIGRATOR_PASSWORD
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'orchestra_migrator') AS missing \gset
\if :missing
CREATE ROLE orchestra_migrator LOGIN PASSWORD :'password';
\endif
GRANT CONNECT, CREATE ON DATABASE :"db" TO orchestra_migrator;
\getenv password API_PASSWORD
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'orchestra_api') AS missing \gset
\if :missing
CREATE ROLE orchestra_api LOGIN PASSWORD :'password';
\endif
GRANT CONNECT ON DATABASE :"db" TO orchestra_api;
\getenv password ORCHESTRATOR_PASSWORD
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'orchestra_orchestrator') AS missing \gset
\if :missing
CREATE ROLE orchestra_orchestrator LOGIN PASSWORD :'password';
\endif
GRANT CONNECT ON DATABASE :"db" TO orchestra_orchestrator;
\getenv password SCHEDULER_PASSWORD
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'orchestra_scheduler') AS missing \gset
\if :missing
CREATE ROLE orchestra_scheduler LOGIN PASSWORD :'password';
\endif
GRANT CONNECT ON DATABASE :"db" TO orchestra_scheduler;
\getenv password READONLY_PASSWORD
SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'orchestra_readonly') AS missing \gset
\if :missing
CREATE ROLE orchestra_readonly LOGIN PASSWORD :'password';
\endif
GRANT CONNECT ON DATABASE :"db" TO orchestra_readonly;
GRANT CREATE ON SCHEMA public TO orchestra_migrator;
SQL
