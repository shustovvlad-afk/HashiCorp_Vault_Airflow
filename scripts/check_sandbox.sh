#!/usr/bin/env bash
# Проверка критериев готовности из AGENTS.md на запущенной песочнице.
# Запуск: ./scripts/check_sandbox.sh   (после запуска стеков Vault и Airflow и прогона mdm_to_be и ai_office_to_be)
set -uo pipefail
cd "$(dirname "$0")/.."

PASS=0; FAIL=0
ok()   { echo "  [OK]   $*"; PASS=$((PASS + 1)); }
bad()  { echo "  [FAIL] $*"; FAIL=$((FAIL + 1)); }
dc()   { docker compose -f docker-compose.airflow.yml "$@"; }   # стек Airflow
dv()   { docker compose -f docker-compose.vault.yml "$@"; }     # стек Vault
sql()  { dc exec -T airflow-db psql -U airflow -tAc "$1"; }
pyW()  { dc exec -T "$1" python -c "$2" 2>&1; }                 # python на воркере команды
SA_TOKEN=/var/run/secrets/kubernetes.io/serviceaccount/token

set -a; . ./.env; set +a
MDM_SECRET="mdm/${PG_HOST}/bi_teams/${MDM_PG_USER:-mdm_reader}"
AI_SECRET="ai_office/${PG_HOST}/bi_teams/${AI_OFFICE_PG_USER:-ai_office_reader}"

echo "1. В метабазе Airflow нет паролей соединений"
n=$(sql "select count(*) from connection where coalesce(password,'') <> '' or coalesce(extra,'') ilike '%password%'")
[[ "$n" == "0" ]] && ok "соединений с паролями: 0" || bad "соединений с паролями: $n"

echo "2. Airflow не зависит от Vault: secrets backend не настроен"
for svc in airflow-scheduler airflow-webserver airflow-worker-mdm airflow-worker-ai-office; do
  b=$(dc exec -T "$svc" airflow config get-value secrets backend 2>/dev/null | tr -d '\r')
  [[ -z "$b" ]] && ok "$svc: secrets backend пуст" || bad "$svc: secrets backend = $b"
done

echo "3. Каждая команда получает доступ к своей базе и не видит секреты другой"
# check_team <воркер> <свой секрет> <чужой секрет>
check_team() {
  local out
  out=$(pyW "$1" '
import hvac, pathlib, logging; logging.disable(logging.CRITICAL)
from vault_db import postgres_hook, SecretNotFound
team, s, d, l = "'"$2"'".split("/")
print("own:" + str(postgres_hook(s, d, l).get_first("SELECT 1")[0]))
try: postgres_hook(s, d, "postgres"); print("unknown:LEAK")
except SecretNotFound: print("unknown:notfound")
c = hvac.Client(url="http://vault:8200")
c.auth.jwt.jwt_login(role="airflow-worker", jwt=pathlib.Path("'"$SA_TOKEN"'").read_text().strip())
for p in ("'"$3"'", "other_team/h/db/u"):
    try: c.secrets.kv.v2.read_secret_version(path=p, mount_point="airflow", raise_on_deleted_version=True); print("other:LEAK " + p)
    except hvac.exceptions.Forbidden: print("other:forbidden " + p)
')
  grep -q "own:1" <<<"$out"               && ok "$1: postgres_hook($2) работает"   || bad "$1: своя база недоступна: $out"
  grep -q "unknown:notfound" <<<"$out"    && ok "$1: незаведённая учётка: секрета нет" || bad "$1: незаведённая учётка: $out"
  grep -q "other:forbidden $3" <<<"$out"  && ok "$1: чужой секрет airflow/$3: 403"  || bad "$1: чужой секрет доступен: $out"
  grep -q "other:forbidden other_team" <<<"$out" && ok "$1: чужая папка airflow/other_team: 403" || bad "$1: other_team доступна: $out"
}
check_team airflow-worker-mdm       "$MDM_SECRET" "$AI_SECRET"
check_team airflow-worker-ai-office "$AI_SECRET"  "$MDM_SECRET"

echo "4. Токен ServiceAccount работает только у воркера своей команды"
# Украденный токен воркера mdm с адреса вне подсети воркеров (контейнер vault).
tok=$(dc exec -T airflow-worker-mdm cat "$SA_TOKEN")
if dv exec -T -e VAULT_ADDR=http://127.0.0.1:8200 vault \
     vault write -field=token auth/jwt/login role=airflow-worker jwt="$tok" >/dev/null 2>&1; then
  bad "вход с токеном воркера mdm из контейнера vault удался"
else
  ok "токен воркера mdm с чужого адреса отклонён"
fi
# ServiceAccount, который администратор Vault не привязал к команде: вход есть, прав нет.
rogue=$(dv run --rm --no-deps -T --entrypoint sh vault-init /vault-init/issue_sa_token.sh airflow-worker-rogue 2>/dev/null)
out=$(pyW airflow-worker-ai-office '
import hvac
c = hvac.Client(url="http://vault:8200"); c.auth.jwt.jwt_login(role="airflow-worker", jwt="'"$rogue"'")
for p in ("'"$MDM_SECRET"'", "'"$AI_SECRET"'"):
    try: c.secrets.kv.v2.read_secret_version(path=p, mount_point="airflow", raise_on_deleted_version=True); print("LEAK " + p)
    except hvac.exceptions.Forbidden: print("forbidden")
')
[[ $(grep -c '^forbidden$' <<<"$out") == 2 ]] && ok "незарегистрированный ServiceAccount: 403 на секреты обеих команд" \
  || bad "незарегистрированный ServiceAccount: $out"

echo "5. Пароль в логах задач замаскирован"
# check_logs <DAG> <пароль из .env>
check_logs() {
  local logs
  logs=$(dc exec -T airflow-worker-mdm sh -c "cat /opt/airflow/logs/dag_id=$1/run_id=*/task_id=read_own_table/attempt=*.log 2>/dev/null")
  if [[ -z "$logs" ]]; then
    bad "$1: нет логов read_own_table — запустите DAG $1"
  elif grep -q "password: \*\*\*" <<<"$logs" && ! grep -qF -- "${2:-@@none@@}" <<<"$logs"; then
    ok "$1: в логах password: *** и нет значения пароля"
  else
    bad "$1: в логах незамаскированный пароль"
  fi
}
check_logs mdm_to_be       "${MDM_PG_PASSWORD:-}"
check_logs ai_office_to_be "${AI_OFFICE_PG_PASSWORD:-}"

echo "6. Обращения к секретам пишутся в аудит Vault"
for team in mdm ai_office; do
  n=$(dv exec -T vault sh -c "grep -c '\"path\":\"airflow/data/$team/' /vault/logs/audit.log" 2>/dev/null || echo 0)
  [[ "${n:-0}" -gt 0 ]] && ok "записей об обращениях к секретам $team: $n" || bad "в аудит-логе нет обращений к airflow/data/$team/*"
done

echo
echo "Итого: OK=$PASS FAIL=$FAIL"
[[ $FAIL -eq 0 ]]
