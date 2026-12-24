"""Политики кластера Airflow (cluster policies) для разделения команд при KubernetesExecutor.

Каждая задача выполняется в своём поде. В Vault под входит по токену своего
ServiceAccount, а Vault по ServiceAccount определяет команду (сущность ``team-<команда>``)
и пускает только в ``airflow/<metadata.secret_prefix>-*``. Поэтому всё сводится к одному: под задачи
DAG-а команды должен получить ServiceAccount именно этой команды.

Команда — первая папка внутри ``[core] dags_folder``: ``dags/<команда>/...``. Путь берётся
из конфига Airflow, поэтому файл одинаков для тома с DAG-ами (``/opt/airflow/dags``) и
для git-sync (``/opt/airflow/dags/repo/dags``).

1. ``dag_policy`` (DAG processor, при разборе): DAG должен лежать в ``dags/<команда>/``;
   права в UI — только у роли своей команды.
2. ``task_policy`` (DAG processor, при разборе): ``executor_config`` задачи **заменяется
   целиком**. ``pod_override`` и ``pod_template_file`` из кода DAG-а отбрасываются, вместо
   них — ServiceAccount, метки и ``VAULT_KV_PREFIX`` команды. У mapped-задач
   (``.expand()``) ``executor_config`` без сеттера, его меняем в ``partial_kwargs``.
3. ``pod_mutation_hook`` (scheduler, последний шаг перед созданием пода): команда DAG-а
   берётся из метабазы по ``dag_id`` (файл DAG-а), ServiceAccount, метки и
   ``VAULT_KV_PREFIX`` пода должны ей соответствовать, иначе под не создаётся и задача
   падает. Поды с ServiceAccount команды не от KubernetesExecutor запрещены.

DAG-и вне папок команд по умолчанию отклоняются. На время переезда существующих DAG-ов
можно задать всем компонентам Airflow ``AIRFLOW_ALLOW_DAGS_WITHOUT_TEAM=true`` (Helm:
``env``): такие DAG-и работают как раньше, с ServiceAccount из шаблона пода, а под с
ServiceAccount или метками команды для них не создаётся. Ограничение режима: ServiceAccount
шаблона пода из чарта (``airflow`` в чарте airflow-helm 8.9.0, как в prod) вправе создавать
поды, поэтому код такого DAG-а может создать под с ServiceAccount команды напрямую через API
Kubernetes, мимо политики.

Права в Kubernetes: создавать поды может только ServiceAccount scheduler (в чарте 8.9.0 он
общий с webserver). У DAG processor (где выполняется код DAG-файлов при разборе) и у
ServiceAccount команд таких прав нет.

Новая команда добавляется в ``TEAMS`` вместе со своим ServiceAccount
(k8s/airflow/base.yaml) и сущностью в Vault (vault/init.sh), см. README.
"""

from __future__ import annotations

import os
from pathlib import Path

from airflow.configuration import conf
from airflow.exceptions import AirflowClusterPolicyViolation

DAGS_ROOT = Path(os.path.normpath(conf.get("core", "dags_folder")))

# Переходный режим: не отклонять DAG-и, которые ещё не разложены по папкам команд.
ALLOW_DAGS_WITHOUT_TEAM = (
    os.environ.get("AIRFLOW_ALLOW_DAGS_WITHOUT_TEAM", "").strip().lower() == "true"
)

# Команда → ServiceAccount подов её задач.
TEAMS = {
    "mdm": "airflow-worker-mdm",
    "ai_office": "airflow-worker-ai-office",
}
TEAM_LABEL = "airflow-team"
VAULT_PREFIXES = {"mdm": "prod/mdm/mdm", "ai_office": "prod/mdm/aioffice"}
VAULT_LABEL = "vault-client"  # NetworkPolicy пускает к Vault только поды с этой меткой


def _team_of(fileloc: str | None) -> str | None:
    if not fileloc:
        return None
    # normpath, а не resolve(): при git-sync папка DAG-ов — симлинк на рабочую копию,
    # после resolve() путь выходит за DAGS_ROOT.
    try:
        rel = Path(os.path.normpath(fileloc)).relative_to(DAGS_ROOT)
    except ValueError:
        return None
    if len(rel.parts) > 1 and rel.parts[0] in TEAMS:
        return rel.parts[0]
    return None


def _executor_config(team: str) -> dict:
    from kubernetes.client import models as k8s

    return {
        "pod_override": k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(labels={TEAM_LABEL: team, VAULT_LABEL: "true"}),
            spec=k8s.V1PodSpec(
                service_account_name=TEAMS[team],
                containers=[
                    k8s.V1Container(
                        name="base",
                        env=[k8s.V1EnvVar(name="VAULT_KV_PREFIX", value=VAULT_PREFIXES[team])],
                    )
                ],
            ),
        )
    }


def dag_policy(dag):
    team = _team_of(dag.fileloc)
    if team is None:
        if ALLOW_DAGS_WITHOUT_TEAM:
            return
        raise AirflowClusterPolicyViolation(
            f"DAG {dag.dag_id} ({dag.fileloc}) должен лежать в папке команды: "
            f"{', '.join(f'dags/{t}/' for t in sorted(TEAMS))}"
        )
    dag.tags = sorted(set(dag.tags or ()) | {team})
    dag.access_control = {team: {"can_read", "can_edit", "can_delete"}}


def task_policy(task):
    from airflow.models.mappedoperator import MappedOperator

    dag = getattr(task, "dag", None)
    team = _team_of(dag.fileloc if dag else None)
    if team is None:
        if ALLOW_DAGS_WITHOUT_TEAM:
            return  # чужой ServiceAccount в executor_config отклонит pod_mutation_hook
        raise AirflowClusterPolicyViolation(
            f"задача {task.task_id}: DAG должен лежать в папке команды"
        )
    config = _executor_config(team)
    if isinstance(task, MappedOperator):
        task.partial_kwargs["executor_config"] = config
    else:
        task.executor_config = config


def _team_of_dag_id(dag_id: str | None) -> str | None:
    if not dag_id:
        return None
    from sqlalchemy import select

    from airflow.models.dag import DagModel
    from airflow.utils.session import create_session

    with create_session() as session:
        fileloc = session.scalar(select(DagModel.fileloc).where(DagModel.dag_id == dag_id))
    return _team_of(fileloc)


def pod_mutation_hook(pod):
    from airflow.exceptions import AirflowException

    labels = pod.metadata.labels or {}
    sa = pod.spec.service_account_name

    if labels.get("kubernetes_executor") != "True":
        # Под не от KubernetesExecutor (например, KubernetesPodOperator): ServiceAccount
        # команды и доступ к Vault ему не положены.
        if sa in TEAMS.values() or labels.get(VAULT_LABEL):
            raise AirflowException(f"под {pod.metadata.name}: ServiceAccount {sa} запрещён")
        return

    dag_id = (pod.metadata.annotations or {}).get("dag_id")
    team = _team_of_dag_id(dag_id)
    env = {
        e.name: e.value
        for c in pod.spec.containers or ()
        if c.name == "base"
        for e in (c.env or ())
    }
    problems = []
    if team is None:
        if not ALLOW_DAGS_WITHOUT_TEAM:
            problems.append("DAG не в папке команды")
        elif sa in TEAMS.values() or labels.get(VAULT_LABEL) or labels.get(TEAM_LABEL):
            problems.append(f"DAG без команды просит доступ команды (ServiceAccount {sa})")
    else:
        if sa != TEAMS[team]:
            problems.append(f"ServiceAccount {sa}, а нужен {TEAMS[team]}")
        if labels.get(TEAM_LABEL) != team:
            problems.append(f"метка {TEAM_LABEL}={labels.get(TEAM_LABEL)}")
        if env.get("VAULT_KV_PREFIX") != VAULT_PREFIXES[team]:
            problems.append(f"VAULT_KV_PREFIX={env.get('VAULT_KV_PREFIX')}")
    if problems:
        raise AirflowException(
            f"под задачи DAG-а {dag_id} (команда {team}) отклонён: {'; '.join(problems)}"
        )
