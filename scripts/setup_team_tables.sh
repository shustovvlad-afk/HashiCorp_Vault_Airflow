#!/usr/bin/env bash
# Таблица команды mdm в PostgreSQL (PG_HOST из .env) и учётка, которая читает только её.
#
#   база bi_teams
#   └── схема mdm: таблица mdm.mdm_data  ← SELECT только у MDM_PG_USER (mdm_reader)
#
# Идемпотентен: повторный запуск ничего не дублирует, пароль приводит к значению из .env.
#
# Пароль учётки хранится только в .env и Vault: airflow/mdm/<PG_HOST>/bi_teams/<MDM_PG_USER>
# (секрет пишет vault/init.sh). DAG получает его через модуль vault_db.
set -euo pipefail
cd "$(dirname "$0")/.."

set -a; . ./.env; set +a
: "${MDM_PG_USER:?задайте MDM_PG_USER в .env}"
: "${MDM_PG_PASSWORD:?задайте MDM_PG_PASSWORD в .env}"
export PGPASSWORD="$PG_ADMIN_PASSWORD" MDM_PG_USER MDM_PG_PASSWORD

# psql из образа postgres в сети vault-airflow (так же PG_HOST видит Vault):
# сначала запустите стек Vault (docker-compose.vault.yml).
# Пароли передаются через окружение, а не аргументами командной строки.
docker run --rm -i --network vault-airflow --add-host host.docker.internal:host-gateway \
  -e PGPASSWORD -e MDM_PG_USER -e MDM_PG_PASSWORD \
  postgres:16-alpine psql \
  -h "$PG_HOST" -p "${PG_PORT:-5432}" -U "$PG_ADMIN_USER" -d "${PG_DB:-postgres}" \
  -v ON_ERROR_STOP=1 -q <<'SQL'
\getenv mdm_usr MDM_PG_USER
\getenv mdm_pw MDM_PG_PASSWORD

SELECT 'CREATE DATABASE bi_teams'
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'bi_teams') \gexec

SELECT format('CREATE ROLE %I LOGIN', :'mdm_usr')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'mdm_usr') \gexec
ALTER ROLE :"mdm_usr"   WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'mdm_pw';

-- В базу пускаем только учётку команды (и суперпользователей).
REVOKE CONNECT, TEMPORARY ON DATABASE bi_teams FROM PUBLIC;
GRANT CONNECT ON DATABASE bi_teams TO :"mdm_usr";

\connect bi_teams
-- В public никто ничего не создаёт и не читает.
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- Команда МДМ
CREATE SCHEMA IF NOT EXISTS mdm;
REVOKE ALL ON SCHEMA mdm FROM PUBLIC;
CREATE TABLE IF NOT EXISTS mdm.mdm_data (
  id    serial PRIMARY KEY,
  value text   NOT NULL
);
INSERT INTO mdm.mdm_data (value)
SELECT 'Данные команды МДМ (mdm.mdm_data)'
 WHERE NOT EXISTS (SELECT FROM mdm.mdm_data);
REVOKE ALL ON mdm.mdm_data FROM PUBLIC;
GRANT USAGE ON SCHEMA mdm TO :"mdm_usr";
GRANT SELECT ON mdm.mdm_data TO :"mdm_usr";

SELECT format('%s: USAGE mdm=%s, SELECT mdm.mdm_data=%s', r,
              has_schema_privilege(r, 'mdm', 'USAGE'),
              has_table_privilege(r, 'mdm.mdm_data', 'SELECT')) AS privileges
  FROM unnest(ARRAY[:'mdm_usr']) AS r;
SQL
echo "Готово: база bi_teams, mdm.mdm_data → ${MDM_PG_USER} (только SELECT)."
