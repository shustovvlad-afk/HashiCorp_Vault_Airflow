#!/usr/bin/env bash
# Кейс «обычное соединение со статическим пользователем»: создаёт в PostgreSQL
# (PG_HOST из .env) базу vault_test, таблицу test со строкой и пользователя
# VAULT_TEST_PG_USER с правом только читать эту таблицу.
# Идемпотентен: повторный запуск ничего не дублирует, пароль приводит к значению из .env.
#
# Нужен для антипримера «до Vault» (dags/team_opera/pg_before_vault.py,
# соединение pg_vault_test_metastore в метабазе Airflow). В Vault этой учётки нет.
set -euo pipefail
cd "$(dirname "$0")/.."

set -a; . ./.env; set +a
: "${VAULT_TEST_PG_USER:?задайте VAULT_TEST_PG_USER в .env}"
: "${VAULT_TEST_PG_PASSWORD:?задайте VAULT_TEST_PG_PASSWORD в .env}"
export PGPASSWORD="$PG_ADMIN_PASSWORD" VAULT_TEST_PG_USER VAULT_TEST_PG_PASSWORD

# psql из образа postgres в сети vault-airflow (так же PG_HOST видит Vault):
# сначала запустите стек Vault (docker-compose.vault.yml).
# Пароли передаются через окружение, а не аргументами командной строки.
docker run --rm -i --network vault-airflow --add-host host.docker.internal:host-gateway \
  -e PGPASSWORD -e VAULT_TEST_PG_USER -e VAULT_TEST_PG_PASSWORD \
  postgres:16-alpine psql \
  -h "$PG_HOST" -p "${PG_PORT:-5432}" -U "$PG_ADMIN_USER" -d "${PG_DB:-postgres}" \
  -v ON_ERROR_STOP=1 -q <<'SQL'
\getenv usr VAULT_TEST_PG_USER
\getenv pw VAULT_TEST_PG_PASSWORD

SELECT 'CREATE DATABASE vault_test'
 WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'vault_test') \gexec
SELECT format('CREATE ROLE %I LOGIN', :'usr')
 WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'usr') \gexec
ALTER ROLE :"usr" WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'pw';

-- В базу пускаем только этого пользователя (и суперпользователей).
REVOKE CONNECT ON DATABASE vault_test FROM PUBLIC;
GRANT CONNECT ON DATABASE vault_test TO :"usr";

\connect vault_test
CREATE TABLE IF NOT EXISTS test (
  id    serial PRIMARY KEY,
  value text   NOT NULL
);
INSERT INTO test (value)
SELECT 'Hello from vault_test! Это строка из PostgreSQL.'
 WHERE NOT EXISTS (SELECT FROM test);

GRANT USAGE ON SCHEMA public TO :"usr";
GRANT SELECT ON test TO :"usr";

SELECT 'vault_test.test: ' || value AS result FROM test ORDER BY id LIMIT 1;
SQL
echo "Готово: база vault_test, таблица test, пользователь ${VAULT_TEST_PG_USER} (только SELECT)."
