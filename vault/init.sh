#!/bin/sh
# Первичная настройка Vault для песочницы. Идемпотентна: можно запускать повторно.
# Выполняется в контейнере vault-init с root-токеном; Airflow этот токен не получает.
set -eu

log() { echo "[vault-init] $*"; }
has() { vault "$1" list -format=json 2>/dev/null | grep -q "\"$2/\""; }

until vault status >/dev/null 2>&1; do log "жду Vault..."; sleep 1; done

# 1. Аудит: каждое обращение к секретам пишется в журнал (значения — в виде HMAC).
has audit file || vault audit enable file file_path=/vault/logs/audit.log
log "аудит включён: /vault/logs/audit.log"

# 2. Движки.
has secrets airflow  || vault secrets enable -path=airflow -version=2 kv
has secrets database || vault secrets enable database
has auth approle     || vault auth enable approle
has auth userpass    || vault auth enable userpass

# 3. Политики.
for p in /vault-init/policies/*.hcl; do
  vault policy write "$(basename "$p" .hcl)" "$p" >/dev/null
done
log "политики: $(vault policy list | tr '\n' ' ')"

# 4. AppRole для воркера каждой команды.
#    Токен и secret_id привязаны к IP воркера (token_bound_cidrs / secret_id_bound_cidrs).
setup_approle() {
  team=$1; ip=$2
  vault write "auth/approle/role/$team" \
    token_policies="$team" token_ttl=15m token_max_ttl=1h \
    secret_id_ttl=0 secret_id_num_uses=0 \
    token_bound_cidrs="$ip/32" secret_id_bound_cidrs="$ip/32" >/dev/null
  out="/out/$team"
  vault read -field=role_id "auth/approle/role/$team/role-id" > "$out/role_id"
  vault write -f -field=secret_id "auth/approle/role/$team/secret-id" > "$out/secret_id"
  chown 50000:0 "$out/role_id" "$out/secret_id"
  chmod 0400 "$out/role_id" "$out/secret_id"
  log "AppRole $team готова (привязка к $ip)"
}
setup_approle team_opera "$TEAM_OPERA_WORKER_IP"
setup_approle team_mdm "$TEAM_MDM_WORKER_IP"

# Администраторы секретов команд (люди): заводят и меняют секреты только своей команды.
for team in team_opera team_mdm; do
  vault write "auth/userpass/users/${team}_admin" \
    password="$VAULT_TEAM_ADMIN_PASSWORD" token_policies="${team}-admin" token_ttl=1h >/dev/null
done
log "userpass: team_opera_admin, team_mdm_admin"

# 5. Секреты команд в KV. В соединениях с vault_dynamic_role нет ни логина, ни пароля.
vault kv put airflow/team_opera/connections/pg_team_opera \
  conn_type=postgres host="$PG_HOST" port="$PG_PORT" schema="$PG_DB" \
  vault_dynamic_role=team_opera_pg >/dev/null
# Обычное соединение со статическим пользователем (кейс vault_test, см. AGENTS.md).
# База и пользователь создаются scripts/setup_vault_test_db.sh.
if [ -n "${VAULT_TEST_PG_PASSWORD:-}" ]; then
  vault kv put airflow/team_opera/connections/pg_vault_test \
    conn_type=postgres host="$PG_HOST" port="$PG_PORT" schema=vault_test \
    login="$VAULT_TEST_PG_USER" password="$VAULT_TEST_PG_PASSWORD" >/dev/null
fi
# Локальная копия прод-соединения pg_bi_mdm (CLSBINDB02 / bi_mdm_prod_01 / svc_airflow_app).
# База и пользователь создаются scripts/setup_bi_mdm_db.sh.
if [ -n "${BI_MDM_PG_PASSWORD:-}" ]; then
  vault kv put airflow/team_opera/connections/pg_bi_mdm \
    conn_type=postgres host="$PG_HOST" port="$PG_PORT" schema=bi_mdm_prod_01 \
    login="$BI_MDM_PG_USER" password="$BI_MDM_PG_PASSWORD" \
    description="Песочница: локальный PostgreSQL в Docker ($PG_HOST:$PG_PORT), база bi_mdm_prod_01, учётка $BI_MDM_PG_USER. Копия прод-коннекта (сервер CLSBINDB02)" >/dev/null
fi
# Таблицы команд в базе bi_teams (scripts/setup_team_tables.sh): у каждой команды
# своя учётка с SELECT только на свою таблицу.
if [ -n "${OPERA_PG_PASSWORD:-}" ]; then
  vault kv put airflow/team_opera/connections/pg_opera \
    conn_type=postgres host="$PG_HOST" port="$PG_PORT" schema=bi_teams \
    login="$OPERA_PG_USER" password="$OPERA_PG_PASSWORD" \
    description="Песочница: локальный PostgreSQL, база bi_teams, таблица opera.opera_data (только чтение)" >/dev/null
fi
vault kv put airflow/team_opera/variables/api_token value="team-opera-sandbox-token-1234567890" >/dev/null

vault kv put airflow/team_mdm/connections/mssql_team_mdm \
  conn_type=mssql host="$MSSQL_HOST" port="$MSSQL_PORT" schema="$MSSQL_DB" \
  vault_dynamic_role=team_mdm_mssql >/dev/null
vault kv put airflow/team_mdm/connections/http_team_mdm \
  conn_type=http host=api.example.com login=svc_team_mdm password="team-mdm-static-password-0987" >/dev/null
if [ -n "${MDM_PG_PASSWORD:-}" ]; then
  vault kv put airflow/team_mdm/connections/pg_mdm \
    conn_type=postgres host="$PG_HOST" port="$PG_PORT" schema=bi_teams \
    login="$MDM_PG_USER" password="$MDM_PG_PASSWORD" \
    description="Песочница: локальный PostgreSQL, база bi_teams, таблица mdm.mdm_data (только чтение)" >/dev/null
fi
vault kv put airflow/team_mdm/variables/api_token value="team-mdm-sandbox-token-0987654321" >/dev/null
log "секреты команд записаны в KV airflow/"

# 6. Динамические учётки БД. Если БД недоступна — предупреждаем и продолжаем:
#    KV-секреты и разграничение работают и без неё.
if vault write database/config/team_opera_pg \
     plugin_name=postgresql-database-plugin \
     connection_url="postgresql://{{username}}:{{password}}@${PG_HOST}:${PG_PORT}/${PG_DB}?sslmode=${PG_SSLMODE:-disable}" \
     username="$PG_ADMIN_USER" password="$PG_ADMIN_PASSWORD" \
     allowed_roles=team_opera_pg >/dev/null; then
  vault write database/roles/team_opera_pg db_name=team_opera_pg \
    creation_statements=@/vault-init/sql/postgres_create.sql \
    default_ttl=5m max_ttl=15m >/dev/null
  log "PostgreSQL ${PG_HOST}:${PG_PORT}/${PG_DB}: динамическая роль team_opera_pg (TTL 5m, max 15m)"
else
  log "ВНИМАНИЕ: не удалось подключиться к PostgreSQL ${PG_HOST}:${PG_PORT} — динамические учётки team_opera недоступны"
fi

sed "s/__MSSQL_DB__/${MSSQL_DB}/" /vault-init/sql/mssql_create.sql > /tmp/mssql_create.sql
if vault write database/config/team_mdm_mssql \
     plugin_name=mssql-database-plugin \
     connection_url="sqlserver://{{username}}:{{password}}@${MSSQL_HOST}:${MSSQL_PORT}" \
     username="$MSSQL_ADMIN_USER" password="$MSSQL_ADMIN_PASSWORD" \
     allowed_roles=team_mdm_mssql >/dev/null; then
  vault write database/roles/team_mdm_mssql db_name=team_mdm_mssql \
    creation_statements=@/tmp/mssql_create.sql \
    default_ttl=5m max_ttl=15m >/dev/null
  log "MS SQL ${MSSQL_HOST}:${MSSQL_PORT}/${MSSQL_DB}: динамическая роль team_mdm_mssql (TTL 5m, max 15m)"
else
  log "ВНИМАНИЕ: не удалось подключиться к MS SQL ${MSSQL_HOST}:${MSSQL_PORT} — динамические учётки team_mdm недоступны"
fi

log "готово"
