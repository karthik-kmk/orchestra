set -eu
psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
\getenv db POSTGRES_DB
REVOKE ALL ON DATABASE :"db" FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
\getenv password MIGRATOR_PASSWORD
CREATE ROLE orchestra_migrator LOGIN PASSWORD :'password';
GRANT CONNECT, CREATE ON DATABASE :"db" TO orchestra_migrator;
\getenv password API_PASSWORD
CREATE ROLE orchestra_api LOGIN PASSWORD :'password';
GRANT CONNECT ON DATABASE :"db" TO orchestra_api;
\getenv password ORCHESTRATOR_PASSWORD
CREATE ROLE orchestra_orchestrator LOGIN PASSWORD :'password';
GRANT CONNECT ON DATABASE :"db" TO orchestra_orchestrator;
\getenv password SCHEDULER_PASSWORD
CREATE ROLE orchestra_scheduler LOGIN PASSWORD :'password';
GRANT CONNECT ON DATABASE :"db" TO orchestra_scheduler;
GRANT CREATE ON SCHEMA public TO orchestra_migrator;
SQL
