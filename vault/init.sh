#!/bin/sh
# Первичная настройка Vault для песочницы. Идемпотентна: можно запускать повторно.
# Выполняется в контейнере vault-init с root-токеном; Airflow этот токен не получает.
#
# Структура секретов (KV v2, mount airflow):
#   airflow/<команда>/<сервер>/<база>/<учётка>  →  password [, port, conn_type]
set -eu

log() { echo "[vault-init] $*"; }
has() { vault "$1" list -format=json 2>/dev/null | grep -q "\"$2/\""; }

until vault status >/dev/null 2>&1; do log "жду Vault..."; sleep 1; done

# 1. Аудит: каждое обращение к секретам пишется в журнал (значения — в виде HMAC).
has audit file || vault audit enable file file_path=/vault/logs/audit.log
log "аудит включён: /vault/logs/audit.log"

# 2. Движки.
has secrets airflow || vault secrets enable -path=airflow -version=2 kv
has auth approle    || vault auth enable approle
has auth userpass   || vault auth enable userpass

# 3. Политики.
for p in /vault-init/policies/*.hcl; do
  vault policy write "$(basename "$p" .hcl)" "$p" >/dev/null
done
log "политики: $(vault policy list | tr '\n' ' ')"

# 4. AppRole воркера команды. Токен и secret_id привязаны к IP воркера
#    (token_bound_cidrs / secret_id_bound_cidrs): с другого адреса не сработают.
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
setup_approle mdm "$MDM_WORKER_IP"

# Администратор секретов команды (человек): заводит и меняет только секреты mdm.
vault write auth/userpass/users/mdm_admin \
  password="$VAULT_TEAM_ADMIN_PASSWORD" token_policies="mdm-admin" token_ttl=1h >/dev/null
log "userpass: mdm_admin"

# 5. Секрет команды: учётка MDM_PG_USER к базе bi_teams на PG_HOST
#    (учётку и таблицу mdm.mdm_data создаёт scripts/setup_team_tables.sh).
if [ -n "${MDM_PG_PASSWORD:-}" ]; then
  path="airflow/mdm/${PG_HOST}/bi_teams/${MDM_PG_USER}"
  vault kv put "$path" password="$MDM_PG_PASSWORD" port="$PG_PORT" conn_type=postgres >/dev/null
  log "секрет записан: $path"
else
  log "ВНИМАНИЕ: MDM_PG_PASSWORD не задан — секрет mdm не записан"
fi

# 6. Секрет команды: учётка DATAMART_PG_USER к базе DATAMART_PG_DB на DATAMART_PG_HOST
#    (svc_ddaa_owner в bi_datamart_prod_01 на CLSBINDB02; учётка уже есть в БД).
if [ -n "${DATAMART_PG_PASSWORD:-}" ]; then
  path="airflow/mdm/${DATAMART_PG_HOST}/${DATAMART_PG_DB}/${DATAMART_PG_USER}"
  vault kv put "$path" password="$DATAMART_PG_PASSWORD" port="$DATAMART_PG_PORT" conn_type=postgres >/dev/null
  log "секрет записан: $path"
else
  log "ВНИМАНИЕ: DATAMART_PG_PASSWORD не задан — секрет ${DATAMART_PG_USER:-svc_ddaa_owner} не записан"
fi

log "готово"
