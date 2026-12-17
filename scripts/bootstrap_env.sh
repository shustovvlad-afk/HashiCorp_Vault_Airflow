#!/usr/bin/env bash
# Создаёт .env из .env.example и генерирует случайные ключи и пароли учёток.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ -f .env ]]; then
  echo ".env уже существует — ничего не меняю."
  exit 0
fi

rand_b64() { python3 -c 'import base64,os;print(base64.urlsafe_b64encode(os.urandom(32)).decode())' 2>/dev/null \
  || openssl rand -base64 32 | tr '+/' '-_'; }
rand_hex() { python3 -c 'import secrets;print(secrets.token_hex(16))' 2>/dev/null || openssl rand -hex 16; }

cp .env.example .env
sed -i.bak \
  -e "s|^VAULT_ROOT_TOKEN=.*|VAULT_ROOT_TOKEN=$(rand_hex)|" \
  -e "s|^AIRFLOW_FERNET_KEY=.*|AIRFLOW_FERNET_KEY=$(rand_b64)|" \
  -e "s|^AIRFLOW_WEBSERVER_SECRET_KEY=.*|AIRFLOW_WEBSERVER_SECRET_KEY=$(rand_hex)|" \
  -e "s|^VAULT_TEST_PG_PASSWORD=.*|VAULT_TEST_PG_PASSWORD=$(rand_hex)|" \
  -e "s|^MDM_PG_PASSWORD=.*|MDM_PG_PASSWORD=$(rand_hex)|" \
  -e "s|^AI_OFFICE_PG_PASSWORD=.*|AI_OFFICE_PG_PASSWORD=$(rand_hex)|" \
  -e "s|^AIRFLOW_DB_PASSWORD=.*|AIRFLOW_DB_PASSWORD=$(rand_hex)|" \
  .env
rm -f .env.bak
echo "Создан .env. Проверьте параметры PG_* — это ваш PostgreSQL."
