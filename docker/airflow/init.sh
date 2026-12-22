#!/usr/bin/env bash
# Пользователь admin, роли и пользователи команд в Airflow. Метабазу создаёт Helm-чарт
# (Job db-migrations); этот скрипт scripts/k8s_up.sh выполняет в поде scheduler.
# ADMIN_PASSWORD и TEAM_PASSWORD передаются через окружение.
set -euo pipefail

TEAMS="mdm ai_office"
airflow sync-perm >/dev/null

if airflow users list -o plain 2>/dev/null | awk '{print $2}' | grep -qx admin; then
  echo "Пользователь admin уже есть"
else
  airflow users create -u admin -r Admin -p "${ADMIN_PASSWORD}" -f admin -l Sandbox -e admin@example.com >/dev/null
  echo "Пользователь admin создан"
fi

# Роль команды: базовый доступ к UI без глобальных прав на DAG-и и без
# Connections/Variables. Права на конкретные DAG-и выдаёт политика кластера
# (config/airflow_local_settings.py) через access_control.
for team in $TEAMS; do
  airflow roles create "$team" >/dev/null
  airflow roles add-perms "$team" -r Website "My Profile" "My Password" -a can_read >/dev/null
  airflow roles add-perms "$team" -r "My Profile" "My Password" -a can_edit >/dev/null
  airflow roles add-perms "$team" -r "DAG Runs" "Task Instances" -a can_read can_create can_edit can_delete >/dev/null
  airflow roles add-perms "$team" -r "Task Logs" "DAG Dependencies" "DAG Warnings" ImportError "Audit Logs" -a can_read >/dev/null
  airflow roles add-perms "$team" -r Browse DAGs "DAG Runs" "Task Instances" "DAG Dependencies" Documentation Docs -a menu_access >/dev/null
  if airflow users list -o plain 2>/dev/null | awk '{print $2}' | grep -qx "$team"; then
    echo "Пользователь $team уже есть"
  else
    airflow users create -u "$team" -r "$team" -p "${TEAM_PASSWORD}" -f "$team" -l Sandbox -e "$team@example.com" >/dev/null
    echo "Пользователь $team создан"
  fi
done
