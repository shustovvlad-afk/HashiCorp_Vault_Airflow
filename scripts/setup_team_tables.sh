#!/usr/bin/env bash
# Таблицы команд в одной базе PostgreSQL (PG_HOST из .env): у каждой команды своя
# схема, своя таблица и своя учётка, которая читает только свою таблицу.
#
#   база bi_teams
#   ├── схема opera: таблица opera.opera_data  ← SELECT только у OPERA_PG_USER (opera_reader)
#   └── схема mdm:   таблица mdm.mdm_data      ← SELECT только у MDM_PG_USER   (mdm_reader)
#
# Без USAGE на чужую схему учётка не может ни читать чужую таблицу, ни обращаться к ней.
# Идемпотентен: повторный запуск ничего не дублирует, пароли приводит к значениям из .env.
#
# Соединения pg_opera и pg_mdm в Vault (airflow/team_opera/…, airflow/team_mdm/…)
# создаёт vault/init.sh. Пароли хранятся только в .env и Vault.
set -euo pipefail
cd "$(dirname "$0")/.."

set -a; . ./.env; set +a
: "${OPERA_PG_USER:?задайте OPERA_PG_USER в .env}"
: "${OPERA_PG_PASSWORD:?задайте OPERA_PG_PASSWORD в .env}"
: "${MDM_PG_USER:?задайте MDM_PG_USER в .env}"
: "${MDM_PG_PASSWORD:?задайте MDM_PG_PASSWORD в .env}"
export PGPASSWORD="$PG_ADMIN_PASSWORD" OPERA_PG_USER OPERA_PG_PASSWORD MDM_PG_USER MDM_PG_PASSWORD

# psql из образа postgres в сети vault-airflow (так же PG_HOST видит Vault):
# сначала запустите стек Vault (docker-compose.vault.yml).
# Пароли передаются через окружение, а не аргументами командной строки.
docker run --rm -i --network vault-airflow --add-host host.docker.internal:host-gateway \
  -e PGPASSWORD -e OPERA_PG_USER -e OPERA_PG_PASSWORD -e MDM_PG_USER -e MDM_PG_PASSWORD \
  postgres:16-alpine psql \
  -h "$PG_HOST" -p "${PG_PORT:-5432}" -U "$PG_ADMIN_USER" -d "${PG_DB:-postgres}" \
  -v ON_ERROR_STOP=1 -q <<'SQL'
\getenv opera_usr OPERA_PG_USER
\getenv opera_pw OPERA_PG_PASSWORD
\getenv mdm_usr MDM_PG_USER
\getenv mdm_pw MDM_PG_PASSWORD

SELECT 'CREATE DATABASE bi_teams'
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'bi_teams') \gexec

SELECT format('CREATE ROLE %I LOGIN', :'opera_usr')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'opera_usr') \gexec
SELECT format('CREATE ROLE %I LOGIN', :'mdm_usr')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'mdm_usr') \gexec
ALTER ROLE :"opera_usr" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'opera_pw';
ALTER ROLE :"mdm_usr"   WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'mdm_pw';

-- В базу пускаем только учётки команд (и суперпользователей).
REVOKE CONNECT, TEMPORARY ON DATABASE bi_teams FROM PUBLIC;
GRANT CONNECT ON DATABASE bi_teams TO :"opera_usr", :"mdm_usr";

\connect bi_teams
-- В public никто ничего не создаёт и не читает.
REVOKE ALL ON SCHEMA public FROM PUBLIC;

-- Команда Опера
CREATE SCHEMA IF NOT EXISTS opera;
REVOKE ALL ON SCHEMA opera FROM PUBLIC;
CREATE TABLE IF NOT EXISTS opera.opera_data (
  id    serial PRIMARY KEY,
  value text   NOT NULL
);
INSERT INTO opera.opera_data (value)
SELECT 'Данные команды Опера (opera.opera_data)'
 WHERE NOT EXISTS (SELECT FROM opera.opera_data);
REVOKE ALL ON opera.opera_data FROM PUBLIC;
GRANT USAGE ON SCHEMA opera TO :"opera_usr";
GRANT SELECT ON opera.opera_data TO :"opera_usr";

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

-- Права крест-накрест явно снимаем (на случай ручных выдач ранее).
REVOKE ALL ON SCHEMA mdm FROM :"opera_usr";
REVOKE ALL ON mdm.mdm_data FROM :"opera_usr";
REVOKE ALL ON SCHEMA opera FROM :"mdm_usr";
REVOKE ALL ON opera.opera_data FROM :"mdm_usr";

SELECT format('%s: USAGE opera=%s, mdm=%s', r,
              has_schema_privilege(r, 'opera', 'USAGE'),
              has_schema_privilege(r, 'mdm', 'USAGE')) AS privileges
  FROM unnest(ARRAY[:'opera_usr', :'mdm_usr']) AS r;
SQL
echo "Готово: база bi_teams, opera.opera_data → ${OPERA_PG_USER}, mdm.mdm_data → ${MDM_PG_USER}."
