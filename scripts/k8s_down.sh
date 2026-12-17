#!/usr/bin/env bash
# Остановка песочницы k3d.
#   ./scripts/k8s_down.sh          остановить кластер (память освобождается, данные метабазы сохраняются;
#                                  Vault в dev-режиме при старте пустой — k8s_up.sh vault)
#   ./scripts/k8s_down.sh delete   удалить кластер целиком (метабаза, Vault); ./logs остаётся
set -euo pipefail
case "${1:-stop}" in
  stop)   k3d cluster stop vault-airflow ;;
  delete) k3d cluster delete vault-airflow ;;
  *)      echo "использование: $0 [stop|delete]" >&2; exit 2 ;;
esac
