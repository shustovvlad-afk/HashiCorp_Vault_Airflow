"""Политики кластера Airflow (cluster policies) для разделения команд.

DAG-файл должен лежать в ``dags/<команда>/``. Все задачи такого DAG-а
принудительно отправляются в Celery-очередь своей команды, которую слушает
только воркер этой команды. Указать в DAG-е другую
очередь (``queue="..."``) нельзя — политика её перезапишет. Поэтому DAG получает
через ``vault_db`` только секреты своей команды (``airflow/<команда>/...``).

Воркер команды входит в Vault по токену своего ServiceAccount; роль и политика Vault
одни на все команды, команду Vault определяет по ServiceAccount. Новая команда
добавляется в ``TEAMS`` вместе со своим воркером и сущностью в Vault (см. README).

Права в UI: DAG видят и запускают только пользователи с ролью своей команды
(роль ``mdm`` создаёт docker/airflow/init.sh).
"""

from __future__ import annotations

from pathlib import Path

from airflow.exceptions import AirflowClusterPolicyViolation

DAGS_ROOT = Path("/opt/airflow/dags")
TEAMS = frozenset({"mdm", "ai_office"})


def _team_of(fileloc: str) -> str | None:
    try:
        rel = Path(fileloc).resolve().relative_to(DAGS_ROOT)
    except ValueError:
        return None
    if len(rel.parts) > 1 and rel.parts[0] in TEAMS:
        return rel.parts[0]
    return None


def dag_policy(dag):
    team = _team_of(dag.fileloc)
    if team is None:
        raise AirflowClusterPolicyViolation(
            f"DAG {dag.dag_id} ({dag.fileloc}) должен лежать в папке команды: "
            f"{', '.join(f'dags/{t}/' for t in sorted(TEAMS))}"
        )
    for task in dag.tasks:
        task.queue = team
    dag.tags = sorted(set(dag.tags or ()) | {team})
    dag.access_control = {team: {"can_read", "can_edit", "can_delete"}}
