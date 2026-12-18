#!/usr/bin/env bash
# Песочница в k3d: кластер, Vault, Airflow (KubernetesExecutor). Идемпотентен:
# повторный запуск обновляет образ, настройки Vault и релиз Helm.
#
#   ./scripts/k8s_up.sh            всё
#   ./scripts/k8s_up.sh vault      только настройка Vault (после перезапуска пода vault)
#
# Нужны: docker, k3d, kubectl, helm; .env (scripts/bootstrap_env.sh).
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=vault-airflow
CHART_VERSION=1.16.0
IMAGE=vault-airflow-sandbox:2.10.5
K="kubectl --context k3d-$CLUSTER"
# Постоянный порт API кластера (иначе k3d выбирает случайный при создании). Слушает все
# адреса компьютера, вход только по клиентскому сертификату из kubeconfig. С другого
# компьютера: server https://<имя>.local:6550 или https://<IP>:6550 в kubeconfig. Имя
# компьютера в локальной сети (<LocalHostName>.local, не меняется при смене IP) и IP en0
# добавляются в сертификат API (K3D_API_SAN — свой список через пробел): без этого нужен
# tls-server-name: localhost, а его учитывает kubectl, но не Headlamp.
# Оба параметра применяются только при создании кластера (k8s_down.sh delete, затем k8s_up.sh).
API_PORT=${K3D_API_PORT:-6550}
API_SAN=${K3D_API_SAN:-"$(scutil --get LocalHostName 2>/dev/null | sed 's/$/.local/') $(ipconfig getifaddr en0 2>/dev/null || true)"}

log() { echo "==> $*"; }
set -a; . ./.env; set +a
: "${VAULT_ROOT_TOKEN:?задайте VAULT_ROOT_TOKEN в .env}"
: "${AIRFLOW_DB_PASSWORD:?задайте AIRFLOW_DB_PASSWORD в .env (scripts/bootstrap_env.sh)}"

# Секрет из пар key=value (идемпотентно).
secret() {  # <namespace> <имя> key=value...
  local ns=$1 name=$2; shift 2
  local args=(); for kv in "$@"; do args+=(--from-literal="$kv"); done
  $K -n "$ns" create secret generic "$name" "${args[@]}" --dry-run=client -o yaml | $K apply -f - >/dev/null
}

# Образ в containerd узла k3d. `k3d image import` с хранилищем образов containerd в
# Docker Desktop тихо ничего не импортирует, поэтому — docker save одной платформы.
import_image() {
  local arch; arch=$(docker info -f '{{.Architecture}}'); [[ $arch == aarch64 ]] && arch=arm64; [[ $arch == x86_64 ]] && arch=amd64
  docker image inspect "$1" >/dev/null 2>&1 || docker pull -q "$1" >/dev/null
  docker save --platform "linux/$arch" "$1" \
    | docker exec -i "k3d-$CLUSTER-server-0" ctr -n k8s.io images import --digests - >/dev/null
}

setup_cluster() {
  if ! k3d cluster list -o json | grep -q "\"name\":\"$CLUSTER\""; then
    log "кластер k3d $CLUSTER"
    mkdir -p logs
    local san_args=() san
    for san in $API_SAN; do san_args+=(--k3s-arg "--tls-san=$san@server:0"); done
    # Один узел с лимитом памяти 4 ГБ: все поды песочницы живут в нём.
    k3d cluster create "$CLUSTER" --servers 1 --agents 0 --no-lb --servers-memory 4g \
      --api-port "0.0.0.0:$API_PORT" ${san_args[@]+"${san_args[@]}"} \
      --k3s-arg "--disable=traefik@server:0" --k3s-arg "--disable=metrics-server@server:0" \
      --k3s-arg "--disable=servicelb@server:0" \
      -p "8080:30080@server:0:direct" \
      -v "$PWD/dags:/opt/sandbox/dags@server:0" -v "$PWD/logs:/opt/sandbox/logs@server:0" \
      --wait
  else
    k3d cluster start "$CLUSTER" >/dev/null 2>&1 || true
  fi
  log "образы"
  docker build -q -f docker/airflow/Dockerfile -t "$IMAGE" . >/dev/null
  for img in "$IMAGE" postgres:16-alpine hashicorp/vault:1.18; do import_image "$img"; done
}

setup_vault() {
  log "Vault"
  $K apply -f k8s/vault/vault.yaml >/dev/null
  secret vault vault-root token="$VAULT_ROOT_TOKEN"
  $K -n vault rollout status deploy/vault --timeout=180s >/dev/null
  $K -n vault create configmap vault-init-files --from-file=init.sh=vault/init.sh \
    --dry-run=client -o yaml | $K apply -f - >/dev/null
  $K -n vault create configmap vault-policies --from-file=vault/policies/ \
    --dry-run=client -o yaml | $K apply -f - >/dev/null
  secret vault vault-init-env \
    VAULT_TOKEN="$VAULT_ROOT_TOKEN" \
    VAULT_TEAM_ADMIN_PASSWORD="${VAULT_TEAM_ADMIN_PASSWORD:-admin}" \
    PG_HOST="$PG_HOST" PG_PORT="${PG_PORT:-5432}" \
    MDM_PG_USER="${MDM_PG_USER:-mdm_reader}" MDM_PG_PASSWORD="${MDM_PG_PASSWORD:-}" \
    AI_OFFICE_PG_USER="${AI_OFFICE_PG_USER:-ai_office_reader}" AI_OFFICE_PG_PASSWORD="${AI_OFFICE_PG_PASSWORD:-}" \
    DATAMART_PG_HOST="${DATAMART_PG_HOST:-CLSBINDB02}" DATAMART_PG_PORT="${DATAMART_PG_PORT:-5432}" \
    DATAMART_PG_DB="${DATAMART_PG_DB:-bi_datamart_prod_01}" DATAMART_PG_USER="${DATAMART_PG_USER:-svc_ddaa_owner}" \
    DATAMART_PG_PASSWORD="${DATAMART_PG_PASSWORD:-}"
  $K -n vault delete job vault-init --ignore-not-found >/dev/null
  $K apply -f k8s/vault/vault-init-job.yaml >/dev/null
  $K -n vault wait --for=condition=complete job/vault-init --timeout=180s >/dev/null \
    || { $K -n vault logs job/vault-init; exit 1; }
  $K -n vault logs job/vault-init | grep '^\[vault-init\]'
}

setup_airflow() {
  log "Airflow: метабаза и секреты"
  $K apply -f k8s/airflow/base.yaml >/dev/null
  secret airflow airflow-db password="$AIRFLOW_DB_PASSWORD"
  secret airflow airflow-metadata \
    connection="postgresql://airflow:$AIRFLOW_DB_PASSWORD@airflow-db.airflow.svc:5432/airflow"
  secret airflow airflow-fernet-key fernet-key="${AIRFLOW_FERNET_KEY:-}"
  secret airflow airflow-webserver-secret-key webserver-secret-key="${AIRFLOW_WEBSERVER_SECRET_KEY:-change-me}"
  $K -n airflow rollout status deploy/airflow-db --timeout=180s >/dev/null

  log "Airflow: Helm-чарт $CHART_VERSION (несколько минут при первом запуске)"
  helm repo add apache-airflow https://airflow.apache.org >/dev/null 2>&1 || true
  helm --kube-context "k3d-$CLUSTER" upgrade --install airflow apache-airflow/airflow \
    -n airflow --version "$CHART_VERSION" -f k8s/airflow/values.yaml \
    --set-file airflowLocalSettings=config/airflow_local_settings.py \
    --set webserver.defaultUser.password="${AIRFLOW_ADMIN_PASSWORD:-admin}" \
    --wait --timeout 15m >/dev/null
  # Политика кластера и DAG-и читаются при старте: перезапуск подхватывает их изменения.
  $K -n airflow rollout restart deploy/airflow-scheduler deploy/airflow-dag-processor >/dev/null
  $K -n airflow rollout status deploy/airflow-scheduler --timeout=300s >/dev/null

  log "Airflow: роли и пользователи команд"
  $K -n airflow exec -i deploy/airflow-scheduler -c scheduler -- \
    env TEAM_PASSWORD="${AIRFLOW_TEAM_PASSWORD:-team}" bash -s < docker/airflow/init.sh
}

case "${1:-all}" in
  vault) setup_vault ;;
  all)   setup_cluster; setup_vault; setup_airflow
         log "Airflow: http://localhost:8080"
         log "Vault UI: kubectl -n vault port-forward svc/vault 8200:8200 → http://localhost:8200" ;;
  *)     echo "использование: $0 [all|vault]" >&2; exit 2 ;;
esac
