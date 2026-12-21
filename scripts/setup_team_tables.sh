#!/usr/bin/env bash
# Таблицы команд в PostgreSQL (PG_HOST из .env) и учётки, каждая читает только свою.
#
#   база vault_test (общая с примером AS IS: public.test, scripts/setup_vault_test_db.sh)
#   ├── схема mdm:       таблица mdm.mdm_data             ← SELECT только у MDM_PG_USER (mdm_reader)
#   └── схема ai_office: таблица ai_office.ai_office_data ← SELECT только у AI_OFFICE_PG_USER (ai_office_reader)
#
# Идемпотентен: повторный запуск ничего не дублирует, пароль приводит к значению из .env.
#
# Пароли учёток хранятся только в .env и Vault: airflow/<команда>/<PG_HOST>/vault_test/<учётка>
# (секреты пишет vault/init.sh). DAG получает их через модуль vault_db.
set -euo pipefail
cd "$(dirname "$0")/.."

set -a; . ./.env; set +a
: "${MDM_PG_USER:?задайте MDM_PG_USER в .env}"
: "${MDM_PG_PASSWORD:?задайте MDM_PG_PASSWORD в .env}"
: "${AI_OFFICE_PG_USER:?задайте AI_OFFICE_PG_USER в .env}"
: "${AI_OFFICE_PG_PASSWORD:?задайте AI_OFFICE_PG_PASSWORD в .env}"
export PGPASSWORD="$PG_ADMIN_PASSWORD" MDM_PG_USER MDM_PG_PASSWORD AI_OFFICE_PG_USER AI_OFFICE_PG_PASSWORD

# psql из образа postgres; PG_HOST — как его видят поды k3d (host.docker.internal = этот компьютер).
# Пароли передаются через окружение, а не аргументами командной строки.
docker run --rm -i --add-host host.docker.internal:host-gateway \
  -e PGPASSWORD -e MDM_PG_USER -e MDM_PG_PASSWORD -e AI_OFFICE_PG_USER -e AI_OFFICE_PG_PASSWORD \
  postgres:16-alpine psql \
  -h "$PG_HOST" -p "${PG_PORT:-5432}" -U "$PG_ADMIN_USER" -d "${PG_DB:-postgres}" \
  -v ON_ERROR_STOP=1 -q <<'SQL'
\getenv mdm_usr MDM_PG_USER
\getenv mdm_pw MDM_PG_PASSWORD
\getenv ai_usr AI_OFFICE_PG_USER
\getenv ai_pw AI_OFFICE_PG_PASSWORD

SELECT 'CREATE DATABASE vault_test'
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'vault_test') \gexec

SELECT format('CREATE ROLE %I LOGIN', :'mdm_usr')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'mdm_usr') \gexec
ALTER ROLE :"mdm_usr"   WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'mdm_pw';
SELECT format('CREATE ROLE %I LOGIN', :'ai_usr')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'ai_usr') \gexec
ALTER ROLE :"ai_usr"    WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'ai_pw';

-- В базу пускаем только учётки команд (и суперпользователей).
REVOKE CONNECT, TEMPORARY ON DATABASE vault_test FROM PUBLIC;
GRANT CONNECT ON DATABASE vault_test TO :"mdm_usr";
GRANT CONNECT ON DATABASE vault_test TO :"ai_usr";

\connect vault_test
-- В public — только таблица test примера AS IS; права на неё выдаёт setup_vault_test_db.sh
-- явно, учётки команд в public ничего не создают и не читают.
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

-- Команда AI Office
CREATE SCHEMA IF NOT EXISTS ai_office;
REVOKE ALL ON SCHEMA ai_office FROM PUBLIC;
CREATE TABLE IF NOT EXISTS ai_office.ai_office_data (
  id    serial PRIMARY KEY,
  value text   NOT NULL
);
INSERT INTO ai_office.ai_office_data (value)
SELECT 'Данные команды AI Office (ai_office.ai_office_data)'
 WHERE NOT EXISTS (SELECT FROM ai_office.ai_office_data);
REVOKE ALL ON ai_office.ai_office_data FROM PUBLIC;
GRANT USAGE ON SCHEMA ai_office TO :"ai_usr";
GRANT SELECT ON ai_office.ai_office_data TO :"ai_usr";

SELECT format('%s: SELECT mdm.mdm_data=%s, SELECT ai_office.ai_office_data=%s', r,
              has_table_privilege(r, 'mdm.mdm_data', 'SELECT'),
              has_table_privilege(r, 'ai_office.ai_office_data', 'SELECT')) AS privileges
  FROM unnest(ARRAY[:'mdm_usr', :'ai_usr']) AS r;
SQL
echo "Готово: база vault_test, mdm.mdm_data → ${MDM_PG_USER}, ai_office.ai_office_data → ${AI_OFFICE_PG_USER} (только SELECT)."
