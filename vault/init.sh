#!/bin/sh
# Первичная настройка Vault для песочницы. Идемпотентна: можно запускать повторно.
# Выполняется в Job vault-init (namespace vault) с root-токеном; Airflow этот токен не получает.
#
# Структура секретов (KV v2, mount airflow):
#   airflow/prod/mdm/<команда>-<имя> → host, database, login, password, port, conn_type
#
# Разграничение команд — без отдельной роли и политики на команду:
#   - одна роль Kubernetes auth airflow-worker и одна политика airflow-team на все команды;
#   - под задачи входит по токену своего ServiceAccount (Vault проверяет его через API кластера);
#   - ServiceAccount команды привязан к сущности команды (identity entity, metadata team=<команда>);
#   - политика пускает только в airflow/<metadata.secret_prefix>-*.
set -eu

log() { echo "[vault-init] $*"; }
has() { vault "$1" list -format=json 2>/dev/null | grep -q "\"$2/\""; }

# Команды песочницы: <команда>:<ServiceAccount подов её задач в namespace AIRFLOW_NAMESPACE>.
TEAMS=${TEAMS:-"mdm:airflow-worker-mdm ai_office:airflow-worker-ai-office"}
AIRFLOW_NAMESPACE=${AIRFLOW_NAMESPACE:-mdm-airflow}

until vault status >/dev/null 2>&1; do log "жду Vault..."; sleep 1; done

# 1. Аудит: каждое обращение к секретам пишется в журнал (значения — в виде HMAC).
has audit file || vault audit enable file file_path=/vault/logs/audit.log
log "аудит включён: /vault/logs/audit.log"

# 2. Движки.
has secrets airflow   || vault secrets enable -path=airflow -version=2 kv
has auth kubernetes   || vault auth enable kubernetes
has auth userpass     || vault auth enable userpass

# 3. Политики: airflow-team (поды задач) и airflow-team-admin (люди) — одни на все команды.
for p in /vault-init/policies/*.hcl; do
  vault policy write "$(basename "$p" .hcl)" "$p" >/dev/null
done
log "политики: $(vault policy list | tr '\n' ' ')"

# 4. Kubernetes auth. Vault работает в том же кластере: адрес API и CA берёт из своего пода,
#    токены подов проверяет через TokenReview от имени ServiceAccount vault.
vault write auth/kubernetes/config kubernetes_host=https://kubernetes.default.svc >/dev/null

# Одна роль на все команды. Пускает любой ServiceAccount из namespace Airflow, но права
# даёт только сущность команды (шаг 5): у scheduler, webserver и других ServiceAccount
# сущности нет, они не прочитают ничего. Токен Vault живёт 15 минут.
vault write auth/kubernetes/role/airflow-worker \
  bound_service_account_names='*' \
  bound_service_account_namespaces="$AIRFLOW_NAMESPACE" \
  alias_name_source=serviceaccount_name \
  token_policies=airflow-team token_ttl=15m token_max_ttl=1h >/dev/null
log "роль kubernetes/airflow-worker (namespace $AIRFLOW_NAMESPACE)"

# 5. Сущности команд: кто к какой команде относится. Это единственное, что
#    заводится в Vault на новую команду (плюс её секреты).
#    bind_identity <сущность> <команда> <метод входа> <имя alias>
bind_identity() {
  name=$1; team=$2; mount=$3; alias=$4
  case "$team" in
    mdm) prefix=prod/mdm/mdm ;;
    ai_office) prefix=prod/mdm/aioffice ;;
    *) log "ОШИБКА: не настроен префикс секретов команды $team"; exit 1 ;;
  esac
  vault write "identity/entity/name/$name" metadata="team=$team" metadata="secret_prefix=$prefix" >/dev/null
  id=$(vault read -field=id "identity/entity/name/$name")
  acc=$(vault read -field=accessor "sys/auth/$mount")
  cur=$(vault write -field=id identity/lookup/entity \
          alias_name="$alias" alias_mount_accessor="$acc" 2>/dev/null || true)
  # У сущности может быть только один alias на метод входа. Старый alias (например, после
  # смены namespace Airflow: airflow/... → mdm-airflow/...) удаляется, иначе Vault ответит
  # «Alias already exists for requested entity and mount accessor».
  if [ -z "$cur" ]; then
    for aid in $(vault list identity/entity-alias/id 2>/dev/null | tail -n +3); do
      [ "$(vault read -field=canonical_id "identity/entity-alias/id/$aid")" = "$id" ] || continue
      [ "$(vault read -field=mount_accessor "identity/entity-alias/id/$aid")" = "$acc" ] || continue
      old=$(vault read -field=name "identity/entity-alias/id/$aid")
      vault delete "identity/entity-alias/id/$aid" >/dev/null
      log "сущность $name: старый alias $mount: $old удалён"
    done
  fi
  if [ -z "$cur" ]; then
    vault write identity/entity-alias name="$alias" canonical_id="$id" mount_accessor="$acc" >/dev/null
  elif [ "$cur" != "$id" ]; then
    log "ОШИБКА: $mount/$alias уже привязан к другой сущности ($cur)"; exit 1
  fi
  log "сущность $name (team=$team) ← $mount: $alias"
}

for t in $TEAMS; do
  team=${t%%:*}; sa=${t#*:}
  # Поды задач команды: alias = <namespace>/<ServiceAccount> (alias_name_source=serviceaccount_name).
  bind_identity "team-$team" "$team" kubernetes "$AIRFLOW_NAMESPACE/$sa"
  # Администратор секретов команды (человек): заводит и меняет только секреты команды.
  vault write "auth/userpass/users/${team}_admin" \
    password="$VAULT_TEAM_ADMIN_PASSWORD" token_policies="airflow-team-admin" token_ttl=1h >/dev/null
  bind_identity "team-$team-admin" "$team" userpass "${team}_admin"
done

# 6. Секреты команд (учётки и таблицы создаёт scripts/setup_team_tables.sh).
put_secret() {  # <путь> <пароль> <порт> <сервер> <база> <учётка>
  if [ -n "$2" ]; then
    vault kv put "$1" password="$2" port="$3" conn_type=postgres \
      host="$4" database="$5" login="$6" >/dev/null
    log "секрет записан: $1"
  else
    log "ВНИМАНИЕ: пароль пуст — секрет $1 не записан"
  fi
}
put_secret "airflow/prod/mdm/mdm-superapp" "${MDM_PG_PASSWORD:-}" "$PG_PORT" "$PG_HOST" vault_test "$MDM_PG_USER"
put_secret "airflow/prod/mdm/aioffice-superapp" "${AI_OFFICE_PG_PASSWORD:-}" "$PG_PORT" "$PG_HOST" vault_test "$AI_OFFICE_PG_USER"
# Пример структуры: svc_ddaa_owner в bi_datamart_prod_01 на CLSBINDB02 (пароль придуманный).
put_secret "airflow/prod/mdm/mdm-datamart" "${DATAMART_PG_PASSWORD:-}" "$DATAMART_PG_PORT" \
  "$DATAMART_PG_HOST" "$DATAMART_PG_DB" "$DATAMART_PG_USER"

log "готово"
