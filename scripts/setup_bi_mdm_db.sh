#!/usr/bin/env bash
# Соединение pg_bi_mdm: локальная копия прод-соединения (CLSBINDB02 / bi_mdm_prod_01 /
# svc_airflow_app). Создаёт в PostgreSQL (PG_HOST из .env) базу bi_mdm_prod_01 и
# пользователя BI_MDM_PG_USER с правом подключаться только к ней.
# Идемпотентен: повторный запуск ничего не дублирует, пароль приводит к значению из .env.
#
# Соединение pg_bi_mdm в Vault (airflow/team_opera/connections/pg_bi_mdm) создаёт
# vault/init.sh. Пароль хранится только в .env и Vault.
set -euo pipefail
cd "$(dirname "$0")/.."

set -a; . ./.env; set +a
: "${BI_MDM_PG_USER:?задайте BI_MDM_PG_USER в .env}"
: "${BI_MDM_PG_PASSWORD:?задайте BI_MDM_PG_PASSWORD в .env}"
export PGPASSWORD="$PG_ADMIN_PASSWORD" BI_MDM_PG_USER BI_MDM_PG_PASSWORD

# psql из образа postgres-local, в сети песочницы (так же PG_HOST видит Vault).
# Пароли передаются через окружение, а не аргументами командной строки.
docker compose --profile local-db run --rm --no-deps -T \
  -e PGPASSWORD -e BI_MDM_PG_USER -e BI_MDM_PG_PASSWORD \
  --entrypoint psql postgres-local \
  -h "$PG_HOST" -p "${PG_PORT:-5432}" -U "$PG_ADMIN_USER" -d "${PG_DB:-postgres}" \
  -v ON_ERROR_STOP=1 -q <<'SQL'
\getenv usr BI_MDM_PG_USER
\getenv pw BI_MDM_PG_PASSWORD

SELECT 'CREATE DATABASE bi_mdm_prod_01'
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'bi_mdm_prod_01') \gexec
SELECT format('CREATE ROLE %I LOGIN', :'usr')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'usr') \gexec
ALTER ROLE :"usr" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'pw';

-- В базу пускаем только этого пользователя (и суперпользователей).
REVOKE CONNECT ON DATABASE bi_mdm_prod_01 FROM PUBLIC;
GRANT CONNECT ON DATABASE bi_mdm_prod_01 TO :"usr";

\connect bi_mdm_prod_01
GRANT USAGE ON SCHEMA public TO :"usr";
SQL
echo "Готово: база bi_mdm_prod_01, пользователь ${BI_MDM_PG_USER}."
