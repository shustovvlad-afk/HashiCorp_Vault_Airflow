#!/usr/bin/env bash
# Разовый под Airflow с доступом к метабазе и Vault — для служебных скриптов
# (scripts/migrate_connections.py). stdin передаётся в под, под удаляется после выполнения.
#
#   ./scripts/airflow_cli.sh [VAR=значение ...] -- <команда>
#
# Пример:
#   T=$(kubectl -n vault exec -it deploy/vault -- vault login -field=token -method=userpass username=mdm_admin)
#   ./scripts/airflow_cli.sh VAULT_TOKEN="$T" -- python - --team mdm --conn-id my_pg \
#     < scripts/migrate_connections.py
#
# У пода нет токена ServiceAccount: в Vault он ходит только с явно переданным VAULT_TOKEN
# (человек-администратор секретов команды). Метка vault-client=true пускает его к Vault
# по сети; создавать поды в namespace mdm-airflow может только платформенная команда.
set -euo pipefail

envs='{"name":"VAULT_ADDR","value":"http://vault.vault.svc:8200"},
  {"name":"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN","valueFrom":{"secretKeyRef":{"name":"airflow-metadata","key":"connection"}}},
  {"name":"AIRFLOW__CORE__FERNET_KEY","valueFrom":{"secretKeyRef":{"name":"airflow-fernet-key","key":"fernet-key"}}}'
while [[ $# -gt 0 && $1 != -- ]]; do
  name=${1%%=*}; value=${1#*=}
  envs+=",$(python3 -c 'import json,sys;print(json.dumps({"name":sys.argv[1],"value":sys.argv[2]}))' "$name" "$value")"
  shift
done
[[ ${1:-} == -- ]] && shift
[[ $# -gt 0 ]] || { echo "использование: $0 [VAR=значение ...] -- <команда>" >&2; exit 2; }
cmd=$(python3 -c 'import json,sys;print(json.dumps(sys.argv[1:]))' "$@")

name="airflow-cli-$RANDOM"   # имя контейнера = имя пода: к нему подключается kubectl run -i
kubectl -n mdm-airflow run "$name" --rm -i --quiet --restart=Never \
  --image=vault-airflow-sandbox:2.10.3 --image-pull-policy=Never --labels=vault-client=true \
  --pod-running-timeout=3m --overrides "$(cat <<JSON
{"spec":{"automountServiceAccountToken":false,"containers":[{"name":"$name",
  "image":"vault-airflow-sandbox:2.10.3","imagePullPolicy":"Never","stdin":true,"stdinOnce":true,
  "command":$cmd,"env":[$envs],
  "resources":{"limits":{"cpu":"1","memory":"768Mi"}}}]}}
JSON
)"
