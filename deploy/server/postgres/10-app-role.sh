#!/bin/sh
(
set -eu
# Database owner is deliberately not the cluster administrator.
psql --username "$POSTGRES_USER" --dbname postgres --set ON_ERROR_STOP=1 \
    --set app_password="$NGINX_QA_DB_PASSWORD" <<'SQL'
CREATE ROLE nginxqa LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'app_password';
CREATE DATABASE nginxqa OWNER nginxqa;
REVOKE CONNECT ON DATABASE nginxqa FROM PUBLIC;
GRANT CONNECT ON DATABASE nginxqa TO nginxqa;
SQL
)
