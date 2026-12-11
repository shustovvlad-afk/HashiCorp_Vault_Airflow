#!/usr/bin/env bash
# Инициализация Airflow: метабаза, роли команд, пользователи.
set -euo pipefail

airflow db migrate
airflow sync-perm

# Роль команды: базовый доступ к UI без глобальных прав на DAG-и и без
# Connections/Variables. Права на конкретные DAG-и выдаёт политика кластера
# (config/airflow_local_settings.py) через access_control.
for team in team_opera team_mdm; do
  airflow roles create "$team" >/dev/null
  airflow roles add-perms "$team" -r Website "My Profile" "My Password" -a can_read >/dev/null
  airflow roles add-perms "$team" -r "My Profile" "My Password" -a can_edit >/dev/null
  airflow roles add-perms "$team" -r "DAG Runs" "Task Instances" -a can_read can_create can_edit can_delete >/dev/null
  airflow roles add-perms "$team" -r "Task Logs" "DAG Dependencies" "DAG Warnings" ImportError "Audit Logs" -a can_read >/dev/null
  airflow roles add-perms "$team" -r Browse DAGs "DAG Runs" "Task Instances" "DAG Dependencies" Documentation Docs -a menu_access >/dev/null
done

create_user() {  # login role password
  if airflow users list -o plain 2>/dev/null | awk '{print $2}' | grep -qx "$1"; then
    echo "Пользователь $1 уже есть"
  else
    airflow users create -u "$1" -r "$2" -p "$3" -f "$1" -l Sandbox -e "$1@example.com"
  fi
}
create_user admin Admin "${ADMIN_PASSWORD}"
create_user team_opera team_opera "${TEAM_PASSWORD}"
create_user team_mdm team_mdm "${TEAM_PASSWORD}"
