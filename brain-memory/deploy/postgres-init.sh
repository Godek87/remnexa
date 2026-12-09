#!/bin/sh
# Runs once on an empty data directory: runtime role without RLS bypass.
set -eu
psql -v ON_ERROR_STOP=1 -U postgres -d fabric \
  -v app_password="$(cat /run/secrets/app_password)" <<'SQL'
CREATE ROLE brain_app LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD :'app_password';
GRANT USAGE, CREATE ON SCHEMA public TO brain_app;
CREATE EXTENSION IF NOT EXISTS vector;
SQL
