#!/bin/sh
# Первичная настройка Vault для песочницы. Идемпотентна: можно запускать повторно.
# Выполняется в контейнере vault-init с root-токеном; Airflow этот токен не получает.
#
# Структура секретов (KV v2, mount airflow):
#   airflow/<команда>/<сервер>/<база>/<учётка>  →  password [, port, conn_type]
#
# Разграничение команд — без отдельной роли и политики на команду:
#   - одна JWT-роль airflow-worker и одна политика airflow-team на все команды;
#   - воркер входит по токену своего ServiceAccount (как в Kubernetes);
#   - ServiceAccount привязан к сущности команды (identity entity, metadata team=<команда>);
#   - политика пускает только в airflow/<metadata.team>/*.
set -eu

log() { echo "[vault-init] $*"; }
has() { vault "$1" list -format=json 2>/dev/null | grep -q "\"$2/\""; }

# Команды песочницы: <команда>:<ServiceAccount воркера>.
TEAMS="mdm:airflow-worker-mdm ai_office:airflow-worker-ai-office"
SA_NAMESPACE=${SA_NAMESPACE:-airflow}
SA_ISSUER=${SA_ISSUER:-https://kubernetes.sandbox.local}
export SA_NAMESPACE SA_ISSUER

until vault status >/dev/null 2>&1; do log "жду Vault..."; sleep 1; done

# 1. Аудит: каждое обращение к секретам пишется в журнал (значения — в виде HMAC).
has audit file || vault audit enable file file_path=/vault/logs/audit.log
log "аудит включён: /vault/logs/audit.log"

# 2. Движки.
has secrets airflow    || vault secrets enable -path=airflow -version=2 kv
has secrets k8s-issuer || vault secrets enable -path=k8s-issuer transit
has auth jwt           || vault auth enable jwt
has auth userpass      || vault auth enable userpass

# 3. Политики: airflow-team (воркеры) и airflow-team-admin (люди) — одни на все команды.
for p in /vault-init/policies/*.hcl; do
  vault policy write "$(basename "$p" .hcl)" "$p" >/dev/null
done
log "политики: $(vault policy list | tr '\n' ' ')"

# 4. Вход воркеров по токену ServiceAccount (JWT auth).
#    В песочнице токены подписывает transit k8s-issuer (см. issue_sa_token.sh),
#    в prod — API-сервер Kubernetes (oidc_discovery_url кластера или Kubernetes auth).
vault read k8s-issuer/keys/sa-signer >/dev/null 2>&1 \
  || vault write -f k8s-issuer/keys/sa-signer type=rsa-2048 >/dev/null
# Публичный ключ в JSON-виде (переводы строк уже экранированы как \n).
pubkey=$(vault read -format=json k8s-issuer/keys/sa-signer \
  | sed -n 's/.*"public_key": "\(-----BEGIN[^"]*\)".*/\1/p' | tail -n 1)
printf '{"jwt_validation_pubkeys":["%s"],"bound_issuer":"%s"}' "$pubkey" "$SA_ISSUER" \
  | vault write auth/jwt/config - >/dev/null

# Одна роль на всех воркеров. Пускает любой ServiceAccount из namespace airflow,
# но права даёт только сущность команды (шаг 5). Токен работает только из подсети
# воркеров (WORKERS_CIDR), живёт 15 минут.
vault write auth/jwt/role/airflow-worker - >/dev/null <<EOF
{
  "role_type": "jwt",
  "bound_audiences": ["vault"],
  "user_claim": "sub",
  "bound_claims": {"/kubernetes.io/namespace": "$SA_NAMESPACE"},
  "claim_mappings": {"/kubernetes.io/serviceaccount/name": "service_account_name"},
  "token_policies": ["airflow-team"],
  "token_ttl": "15m",
  "token_max_ttl": "1h",
  "token_bound_cidrs": ["$WORKERS_CIDR"]
}
EOF
log "JWT-роль airflow-worker (namespace $SA_NAMESPACE, подсеть $WORKERS_CIDR)"

# 5. Сущности команд: кто к какой команде относится. Это единственное, что
#    заводится в Vault на новую команду (плюс её секреты).
#    bind_identity <сущность> <команда> <метод входа> <имя alias>
bind_identity() {
  name=$1; team=$2; mount=$3; alias=$4
  vault write "identity/entity/name/$name" metadata="team=$team" >/dev/null
  id=$(vault read -field=id "identity/entity/name/$name")
  acc=$(vault read -field=accessor "sys/auth/$mount")
  cur=$(vault write -field=id identity/lookup/entity \
          alias_name="$alias" alias_mount_accessor="$acc" 2>/dev/null || true)
  if [ -z "$cur" ]; then
    vault write identity/entity-alias name="$alias" canonical_id="$id" mount_accessor="$acc" >/dev/null
  elif [ "$cur" != "$id" ]; then
    log "ОШИБКА: $mount/$alias уже привязан к другой сущности ($cur)"; exit 1
  fi
  log "сущность $name (team=$team) ← $mount: $alias"
}

for t in $TEAMS; do
  team=${t%%:*}; sa=${t#*:}
  # Воркер команды.
  bind_identity "team-$team" "$team" jwt "system:serviceaccount:$SA_NAMESPACE:$sa"
  # Песочница: «Kubernetes» монтирует воркеру токен его ServiceAccount.
  out="/out/$team"
  sh /vault-init/issue_sa_token.sh "$sa" > "$out/token"
  chown 50000:0 "$out/token"; chmod 0400 "$out/token"
  log "токен ServiceAccount $sa → том vault-sa-$team"
  # Администратор секретов команды (человек): заводит и меняет только секреты команды.
  vault write "auth/userpass/users/${team}_admin" \
    password="$VAULT_TEAM_ADMIN_PASSWORD" token_policies="airflow-team-admin" token_ttl=1h >/dev/null
  bind_identity "team-$team-admin" "$team" userpass "${team}_admin"
done

# 6. Секреты команд (учётки и таблицы создаёт scripts/setup_team_tables.sh).
put_secret() {  # <путь> <пароль> <порт>
  if [ -n "$2" ]; then
    vault kv put "$1" password="$2" port="$3" conn_type=postgres >/dev/null
    log "секрет записан: $1"
  else
    log "ВНИМАНИЕ: пароль пуст — секрет $1 не записан"
  fi
}
put_secret "airflow/mdm/${PG_HOST}/bi_teams/${MDM_PG_USER}" "${MDM_PG_PASSWORD:-}" "$PG_PORT"
put_secret "airflow/ai_office/${PG_HOST}/bi_teams/${AI_OFFICE_PG_USER}" "${AI_OFFICE_PG_PASSWORD:-}" "$PG_PORT"
# Пример структуры: svc_ddaa_owner в bi_datamart_prod_01 на CLSBINDB02 (пароль придуманный).
put_secret "airflow/mdm/${DATAMART_PG_HOST}/${DATAMART_PG_DB}/${DATAMART_PG_USER}" \
  "${DATAMART_PG_PASSWORD:-}" "$DATAMART_PG_PORT"

log "готово"
