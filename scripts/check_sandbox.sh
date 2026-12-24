#!/usr/bin/env bash
# Проверка критериев готовности из AGENTS.md на запущенной песочнице (k3d, KubernetesExecutor).
# Запуск: ./scripts/check_sandbox.sh   (после scripts/k8s_up.sh и прогона mdm_to_be и ai_office_to_be)
set -uo pipefail
cd "$(dirname "$0")/.."

PASS=0; FAIL=0
ok()  { echo "  [OK]   $*"; PASS=$((PASS + 1)); }
bad() { echo "  [FAIL] $*"; FAIL=$((FAIL + 1)); }
NS=mdm-airflow
KA()  { kubectl -n $NS "$@"; }
KV()  { kubectl -n vault "$@"; }
IMAGE=vault-airflow-sandbox:2.8.4

set -a; . ./.env; set +a
MDM_SECRET="prod/mdm/mdm-superapp"
AI_SECRET="prod/mdm/aioffice-superapp"

# Разовый под «как под задачи»: ServiceAccount, метки и окружение, которые ставит политика
# кластера. Python-код — из stdin.   task_pod <ServiceAccount> <команда> [vault-client]
task_pod() {
  local sa=$1 team=$2 vc=${3:-true} name="check-$RANDOM"
  local prefix="prod/mdm/$team"
  [[ "$team" == ai_office ]] && prefix=prod/mdm/aioffice
  # Имя контейнера = имя пода: к нему подключается kubectl run -i.
  KA run "$name" --rm -i --quiet --restart=Never --image=$IMAGE --image-pull-policy=Never \
    --labels="airflow-team=$team,vault-client=$vc" --pod-running-timeout=3m --overrides "$(cat <<JSON
{"spec":{"serviceAccountName":"$sa","containers":[{"name":"$name","image":"$IMAGE",
  "imagePullPolicy":"Never","stdin":true,"stdinOnce":true,"command":["python","-"],
  "env":[{"name":"VAULT_ADDR","value":"http://vault.vault.svc:8200"},
         {"name":"VAULT_KV_MOUNT","value":"airflow"},{"name":"VAULT_AUTH_METHOD","value":"kubernetes"},
         {"name":"VAULT_AUTH_ROLE","value":"airflow-worker"},{"name":"VAULT_KV_PREFIX","value":"$prefix"}],
  "resources":{"limits":{"cpu":"1","memory":"512Mi"}}}]}}
JSON
)" 2>&1
}

echo "1. В метабазе Airflow нет паролей соединений"
n=$(KA exec deploy/airflow-db -- psql -U airflow -tAc \
  "select count(*) from connection where coalesce(password,'') <> '' or coalesce(extra,'') ilike '%password%'")
[[ "$n" == "0" ]] && ok "соединений с паролями: 0" || bad "соединений с паролями: $n"

echo "2. Airflow не зависит от Vault: secrets backend не настроен"
for c in airflow-scheduler:airflow-scheduler airflow-dag-processor:airflow-dag-processor airflow-web:airflow-web; do
  b=$(KA exec "deploy/${c%%:*}" -c "${c#*:}" -- airflow config get-value secrets backend 2>/dev/null | tr -d '\r')
  [[ -z "$b" ]] && ok "${c%%:*}: secrets backend пуст" || bad "${c%%:*}: secrets backend = $b"
done

echo "3. Каждая команда получает доступ к своей базе и не видит секреты другой"
check_team() {  # <ServiceAccount> <команда> <свой секрет> <чужой секрет>
  local out
  out=$(task_pod "$1" "$2" <<PY
import hvac, logging, os, pathlib; logging.disable(logging.CRITICAL)
from vault_db import postgres_hook, SecretNotFound
s, d = "$PG_HOST", "vault_test"
l = "${MDM_PG_USER:-mdm_reader}" if "$2" == "mdm" else "${AI_OFFICE_PG_USER:-ai_office_reader}"
print("own:" + str(postgres_hook(s, d, l).get_first("SELECT 1")[0]))
try: postgres_hook(s, d, "postgres"); print("unknown:LEAK")
except SecretNotFound: print("unknown:notfound")
c = hvac.Client(url=os.environ["VAULT_ADDR"])
c.auth.kubernetes.login(role="airflow-worker", jwt=pathlib.Path("/var/run/secrets/kubernetes.io/serviceaccount/token").read_text())
for p in ("$4", "other_team/h/db/u", "test/mdm/" + "$3".split("/")[-1],
          "prod/other/" + "$3".split("/")[-1], "$2/$PG_HOST/vault_test/" + l):
    try: c.secrets.kv.v2.read_secret_version(path=p, mount_point="airflow", raise_on_deleted_version=True); print("other:LEAK " + p)
    except hvac.exceptions.Forbidden: print("other:forbidden " + p)
PY
)
  grep -q "own:1" <<<"$out"              && ok "$2: postgres_hook($3) работает"     || bad "$2: своя база недоступна: $out"
  grep -q "unknown:notfound" <<<"$out"   && ok "$2: незаведённая учётка: секрета нет" || bad "$2: незаведённая учётка: $out"
  grep -q "other:forbidden $4" <<<"$out" && ok "$2: чужой секрет airflow/$4: 403"    || bad "$2: чужой секрет доступен: $out"
  grep -q "other:forbidden other_team" <<<"$out" && ok "$2: чужая папка airflow/other_team: 403" || bad "$2: other_team доступна: $out"
  [[ $(grep -c '^other:forbidden ' <<<"$out") == 5 ]] && ok "$2: другая команда, среда, кластер и старый путь запрещены" || bad "$2: неполная изоляция: $out"
}
check_team airflow-worker-mdm       mdm       "$MDM_SECRET" "$AI_SECRET"
check_team airflow-worker-ai-office ai_office "$AI_SECRET"  "$MDM_SECRET"

echo "4. Kubernetes: чужой ServiceAccount не получить"
# Чарт 8.9.0 (как в prod): у scheduler, webserver и шаблона пода один ServiceAccount airflow
# с правами на поды — без него KubernetesExecutor не работает. Поэтому DAG-и разбирает DAG
# processor со своим ServiceAccount без прав, а scheduler их не разбирает.
for sa in airflow-dag-processor airflow-worker-mdm airflow-worker-ai-office; do
  r=$(kubectl auth can-i create pods -n $NS --as="system:serviceaccount:$NS:$sa")
  [[ "$r" == "no" ]] && ok "$sa не может создавать поды" || bad "$sa может создавать поды"
done
v=$(KA exec deploy/airflow-scheduler -c airflow-scheduler -- airflow config get-value scheduler standalone_dag_processor 2>/dev/null | tr -d '\r')
[[ "$v" == "True" ]] && ok "scheduler не разбирает DAG-и (standalone_dag_processor=True)" || bad "scheduler разбирает DAG-и: standalone_dag_processor=$v"
v=$(KA get deploy/airflow-dag-processor -o jsonpath='{.spec.template.spec.automountServiceAccountToken}')
[[ "$v" == "false" ]] && ok "в DAG processor не смонтирован токен ServiceAccount" || bad "в DAG processor смонтирован токен ServiceAccount"
out=$(KA exec deploy/airflow-scheduler -c airflow-scheduler -- python -c "
import urllib.request as u
try: u.urlopen('http://vault.vault.svc:8200/v1/sys/health', timeout=4); print('open')
except Exception: print('closed')" 2>/dev/null)
[[ "$out" == *closed* ]] && ok "scheduler не видит Vault по сети (NetworkPolicy)" || bad "scheduler видит Vault"
# ServiceAccount без сущности команды (airflow из Helm-чарта, шаблон пода): вход есть, прав нет.
out=$(task_pod airflow none <<PY
import hvac, os, pathlib
c = hvac.Client(url=os.environ["VAULT_ADDR"])
c.auth.kubernetes.login(role="airflow-worker", jwt=pathlib.Path("/var/run/secrets/kubernetes.io/serviceaccount/token").read_text())
for p in ("$MDM_SECRET", "$AI_SECRET"):
    try: c.secrets.kv.v2.read_secret_version(path=p, mount_point="airflow", raise_on_deleted_version=True); print("LEAK " + p)
    except hvac.exceptions.Forbidden: print("forbidden")
PY
)
[[ $(grep -c '^forbidden$' <<<"$out") == 2 ]] && ok "ServiceAccount без команды (airflow): 403 на секреты обеих команд" \
  || bad "ServiceAccount без команды: $out"

echo "5. Политика кластера: executor_config / pod_override не дают чужой ServiceAccount"
for part in policy:airflow-dag-processor:airflow-dag-processor hook:airflow-scheduler:airflow-scheduler; do
  IFS=: read -r mode deploy container <<<"$part"
  out=$(KA exec -i "deploy/$deploy" -c "$container" -- python - "$mode" < scripts/test_pod_policy.py 2>/dev/null)
  while IFS= read -r line; do
    case $line in "OK   "*) ok "$mode: ${line#OK   }" ;; "FAIL "*) bad "$mode: ${line#FAIL }" ;; esac
  done <<<"$out"
  [[ -n "$out" ]] || bad "$mode: тест не выполнился"
done

echo "6. Пароль в логах задач замаскирован"
check_logs() {  # <DAG> <пароль из .env>
  local logs
  logs=$(cat logs/dag_id="$1"/run_id=*/task_id=read_own_table/attempt=*.log 2>/dev/null)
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

echo "7. Обращения к секретам пишутся в аудит Vault"
for team in mdm aioffice; do
  n=$(KV exec deploy/vault -- sh -c "grep -c '\"path\":\"airflow/data/prod/mdm/$team-' /vault/logs/audit.log" 2>/dev/null || true)
  [[ "${n:-0}" -gt 0 ]] && ok "записей об обращениях к секретам $team: $n" || bad "в аудит-логе нет обращений к airflow/data/prod/mdm/$team-*"
done

echo
echo "Итого: OK=$PASS FAIL=$FAIL"
[[ $FAIL -eq 0 ]]
