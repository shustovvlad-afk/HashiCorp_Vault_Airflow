#!/usr/bin/env bash
# Проверка критериев готовности из AGENTS.md на запущенной песочнице.
# Запуск: ./scripts/check_sandbox.sh   (после запуска стеков Vault и Airflow и прогона демо-DAG-ов)
set -uo pipefail
cd "$(dirname "$0")/.."

PASS=0; FAIL=0
ok()   { echo "  [OK]   $*"; PASS=$((PASS + 1)); }
bad()  { echo "  [FAIL] $*"; FAIL=$((FAIL + 1)); }
dc()   { docker compose -f docker-compose.airflow.yml "$@"; }   # стек Airflow
dv()   { docker compose -f docker-compose.vault.yml "$@"; }     # стек Vault
sql()  { dc exec -T airflow-db psql -U airflow -tAc "$1"; }
pyA()  { dc exec -T airflow-worker-team-opera python -c "$1" 2>&1; }

echo "1. В метабазе Airflow нет паролей соединений"
n=$(sql "select count(*) from connection where coalesce(password,'') <> '' or coalesce(extra,'') ilike '%password%'")
[[ "$n" == "0" ]] && ok "соединений с паролями: 0" || bad "соединений с паролями: $n"

echo "2. Воркер team_opera видит свои секреты и не видит секреты team_mdm"
out=$(pyA '
import hvac, pathlib
r = lambda f: pathlib.Path("/run/vault/" + f).read_text().strip()
c = hvac.Client(url="http://vault:8200"); c.auth.approle.login(role_id=r("role_id"), secret_id=r("secret_id"))
c.secrets.kv.v2.read_secret_version(path="team_opera/connections/pg_opera", mount_point="airflow", raise_on_deleted_version=True)
print("own:ok")
for name, call in [
    ("kv", lambda: c.secrets.kv.v2.read_secret_version(path="team_mdm/connections/pg_mdm", mount_point="airflow", raise_on_deleted_version=True)),
    ("db", lambda: c.secrets.database.generate_credentials(name="team_mdm_mssql")),
]:
    try: call(); print(name + ":LEAK")
    except hvac.exceptions.Forbidden: print(name + ":forbidden")
')
grep -q "own:ok" <<<"$out"       && ok "свой секрет читается"            || bad "свой секрет не читается: $out"
grep -q "kv:forbidden" <<<"$out" && ok "KV team_mdm: 403 Forbidden"        || bad "KV team_mdm доступен: $out"
grep -q "db:forbidden" <<<"$out" && ok "учётки БД team_mdm: 403 Forbidden" || bad "учётки БД team_mdm доступны: $out"

echo "3. Украденные role_id/secret_id не работают с другого адреса"
role_id=$(dc exec -T airflow-worker-team-opera cat /run/vault/role_id)
secret_id=$(dc exec -T airflow-worker-team-opera cat /run/vault/secret_id)
if dv exec -T -e VAULT_ADDR=http://127.0.0.1:8200 vault \
     vault write -field=token auth/approle/login role_id="$role_id" secret_id="$secret_id" >/dev/null 2>&1; then
  bad "вход по AppRole team_opera из контейнера vault удался"
else
  ok "вход по AppRole team_opera с чужого IP отклонён"
fi

echo "4. Динамические учётки БД с коротким TTL"
out=$(pyA '
import hvac, pathlib
r = lambda f: pathlib.Path("/run/vault/" + f).read_text().strip()
c = hvac.Client(url="http://vault:8200"); c.auth.approle.login(role_id=r("role_id"), secret_id=r("secret_id"))
s = c.secrets.database.generate_credentials(name="team_opera_pg")
print("ttl=%d" % s["lease_duration"])
')
ttl=$(grep -o 'ttl=[0-9]*' <<<"$out" | cut -d= -f2)
if [[ -n "$ttl" && "$ttl" -le 900 ]]; then ok "PostgreSQL team_opera: TTL ${ttl}s"; else bad "PostgreSQL team_opera: $out"; fi

echo "5. Пароли в логах задач замаскированы"
masked=0; leaked=0; seen=0
for spec in "team_opera OPERA_PG_PASSWORD" "team_mdm MDM_PG_PASSWORD"; do
  set -- $spec
  logs=$(dc exec -T "airflow-worker-${1//_/-}" sh -c "cat /opt/airflow/logs/dag_id=${1}_pg_own_table/run_id=*/task_id=read_own_table/attempt=*.log 2>/dev/null")
  [[ -n "$logs" ]] && seen=$((seen + 1))
  grep -q "password: \*\*\*" <<<"$logs" && masked=$((masked + 1))
  pw=$(grep "^$2=" .env | cut -d= -f2-)
  [[ -n "$pw" ]] && grep -qF -- "$pw" <<<"$logs" && leaked=$((leaked + 1))
done
if [[ $seen -lt 2 ]]; then
  bad "нет логов read_own_table — запустите team_opera_pg_own_table и team_mdm_pg_own_table"
elif [[ $masked -eq 2 && $leaked -eq 0 ]]; then
  ok "в логах password: *** и нет значений паролей"
else
  bad "в логах есть незамаскированные пароли (masked=$masked, leaked=$leaked)"
fi

echo "6. Обращения к секретам пишутся в аудит Vault"
n=$(dv exec -T vault sh -c 'grep -c "\"path\":\"airflow/data/team_" /vault/logs/audit.log' 2>/dev/null || echo 0)
[[ "${n:-0}" -gt 0 ]] && ok "записей об чтении секретов команд: $n" || bad "в аудит-логе нет обращений к airflow/data/team_*"

echo "7. Учётки команд в PostgreSQL читают только свою таблицу (bi_teams)"
probe='
import logging, sys; logging.disable(logging.CRITICAL)
from airflow.providers.postgres.hooks.postgres import PostgresHook
conn, own, other = sys.argv[1:]
h = PostgresHook(postgres_conn_id=conn)
for name, table in (("own", own), ("other", other)):
    try: h.get_first("SELECT 1 FROM %s LIMIT 1" % table); print(name + ":read")
    except Exception as e: print(name + ":" + type(e).__name__)
'
for spec in "team_opera pg_opera opera.opera_data mdm.mdm_data" "team_mdm pg_mdm mdm.mdm_data opera.opera_data"; do
  set -- $spec
  out=$(dc exec -T "airflow-worker-${1//_/-}" python -c "$probe" "$2" "$3" "$4" 2>&1)
  grep -q "own:read" <<<"$out" && grep -q "other:InsufficientPrivilege" <<<"$out" \
    && ok "$1 ($2): читает $3, к $4 нет доступа" \
    || bad "$1 ($2): $(tr '\n' ' ' <<<"$out" | tail -c 300) — выполните scripts/setup_team_tables.sh и vault-init"
done

echo
echo "Итого: OK=$PASS FAIL=$FAIL"
[[ $FAIL -eq 0 ]]
