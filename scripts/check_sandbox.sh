#!/usr/bin/env bash
# Проверка критериев готовности из AGENTS.md на запущенной песочнице.
# Запуск: ./scripts/check_sandbox.sh   (после запуска стеков Vault и Airflow и прогона mdm_pg_own_table)
set -uo pipefail
cd "$(dirname "$0")/.."

PASS=0; FAIL=0
ok()   { echo "  [OK]   $*"; PASS=$((PASS + 1)); }
bad()  { echo "  [FAIL] $*"; FAIL=$((FAIL + 1)); }
dc()   { docker compose -f docker-compose.airflow.yml "$@"; }   # стек Airflow
dv()   { docker compose -f docker-compose.vault.yml "$@"; }     # стек Vault
sql()  { dc exec -T airflow-db psql -U airflow -tAc "$1"; }
pyW()  { dc exec -T airflow-worker-mdm python -c "$1" 2>&1; }

set -a; . ./.env; set +a
SECRET_PATH="${PG_HOST}/bi_teams/${MDM_PG_USER:-mdm_reader}"

echo "1. В метабазе Airflow нет паролей соединений"
n=$(sql "select count(*) from connection where coalesce(password,'') <> '' or coalesce(extra,'') ilike '%password%'")
[[ "$n" == "0" ]] && ok "соединений с паролями: 0" || bad "соединений с паролями: $n"

echo "2. Airflow не зависит от Vault: secrets backend не настроен"
for svc in airflow-scheduler airflow-webserver airflow-worker-mdm; do
  b=$(dc exec -T "$svc" airflow config get-value secrets backend 2>/dev/null | tr -d '\r')
  [[ -z "$b" ]] && ok "$svc: secrets backend пуст" || bad "$svc: secrets backend = $b"
done

echo "3. Воркер mdm получает доступ к своей базе и не видит чужие секреты"
out=$(pyW '
import hvac, pathlib, logging; logging.disable(logging.CRITICAL)
from vault_db import postgres_hook, SecretNotFound
s, d, l = "'"$SECRET_PATH"'".split("/")
print("own:" + str(postgres_hook(s, d, l).get_first("SELECT 1")[0]))
try: postgres_hook(s, d, "postgres"); print("unknown:LEAK")
except SecretNotFound: print("unknown:notfound")
r = lambda f: pathlib.Path("/run/vault/" + f).read_text().strip()
c = hvac.Client(url="http://vault:8200"); c.auth.approle.login(role_id=r("role_id"), secret_id=r("secret_id"))
try: c.secrets.kv.v2.read_secret_version(path="other_team/h/db/u", mount_point="airflow", raise_on_deleted_version=True); print("other:LEAK")
except hvac.exceptions.Forbidden: print("other:forbidden")
')
grep -q "own:1" <<<"$out"              && ok "postgres_hook($SECRET_PATH): подключение работает" || bad "своя база недоступна: $out"
grep -q "unknown:notfound" <<<"$out"   && ok "незаведённая учётка: секрета нет"                   || bad "незаведённая учётка: $out"
grep -q "other:forbidden" <<<"$out"    && ok "чужая папка airflow/other_team: 403 Forbidden"      || bad "чужая папка доступна: $out"

echo "4. Украденные role_id/secret_id не работают с другого адреса"
role_id=$(dc exec -T airflow-worker-mdm cat /run/vault/role_id)
secret_id=$(dc exec -T airflow-worker-mdm cat /run/vault/secret_id)
if dv exec -T -e VAULT_ADDR=http://127.0.0.1:8200 vault \
     vault write -field=token auth/approle/login role_id="$role_id" secret_id="$secret_id" >/dev/null 2>&1; then
  bad "вход по AppRole mdm из контейнера vault удался"
else
  ok "вход по AppRole mdm с чужого IP отклонён"
fi

echo "5. Пароль в логах задач замаскирован"
logs=$(dc exec -T airflow-worker-mdm sh -c "cat /opt/airflow/logs/dag_id=mdm_pg_own_table/run_id=*/task_id=read_own_table/attempt=*.log 2>/dev/null")
if [[ -z "$logs" ]]; then
  bad "нет логов read_own_table — запустите DAG mdm_pg_own_table"
elif grep -q "password: \*\*\*" <<<"$logs" && ! grep -qF -- "${MDM_PG_PASSWORD:-@@none@@}" <<<"$logs"; then
  ok "в логах password: *** и нет значения пароля"
else
  bad "в логах незамаскированный пароль"
fi

echo "6. Обращения к секретам пишутся в аудит Vault"
n=$(dv exec -T vault sh -c 'grep -c "\"path\":\"airflow/data/mdm/" /vault/logs/audit.log' 2>/dev/null || echo 0)
[[ "${n:-0}" -gt 0 ]] && ok "записей о чтении секретов mdm: $n" || bad "в аудит-логе нет обращений к airflow/data/mdm/*"

echo
echo "Итого: OK=$PASS FAIL=$FAIL"
[[ $FAIL -eq 0 ]]
