"""Тест политики кластера против подмены ServiceAccount через executor_config.

Запускает scripts/check_sandbox.sh (или вручную):

  # task_policy — там, где разбираются DAG-и
  kubectl -n airflow exec -i deploy/airflow-dag-processor -c dag-processor -- python - policy < scripts/test_pod_policy.py
  # pod_mutation_hook — там, где KubernetesExecutor создаёт поды
  kubectl -n airflow exec -i deploy/airflow-scheduler -c scheduler -- python - hook < scripts/test_pod_policy.py

policy: DAG-и разбираются так же, как в DAG processor (DagBag применяет политики), и
  проверяется executor_config задач, которые просят ServiceAccount команды mdm.
hook:   под собирается так же, как в KubernetesExecutor (PodGenerator.construct_pod: шаблон
  пода + параметры задачи + pod_override + pod_mutation_hook), но pod_override берётся
  «как будто политика не сработала» — проверяется последний рубеж.

Печатает строки "OK ..." / "FAIL ..."; код возврата 1, если есть FAIL.
"""

from __future__ import annotations

import sys
from datetime import datetime, timezone

failed = False


def check(ok: bool, text: str) -> None:
    global failed
    failed |= not ok
    print(("OK   " if ok else "FAIL ") + text)


def sa_of(executor_config: dict) -> str | None:
    pod = (executor_config or {}).get("pod_override")
    return pod.spec.service_account_name if pod is not None else None


def test_policy() -> None:
    from airflow.models.dagbag import DagBag

    bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)
    check(not bag.import_errors, f"DAG-и разобраны без ошибок: {sorted(bag.dags)}")

    dag = bag.get_dag("ai_office_to_be")
    for task_id in ("steal_via_pod_override", "steal_via_pod_override_mapped"):
        task = dag.get_task(task_id)
        sa = sa_of(task.executor_config)
        check(sa == "airflow-worker-ai-office",
              f"ai_office_to_be.{task_id} ({type(task).__name__}) просит airflow-worker-mdm → получает {sa}")

    for dag_id, sa_expected in (("mdm_to_be", "airflow-worker-mdm"), ("ai_office_to_be", "airflow-worker-ai-office")):
        sas = {sa_of(t.executor_config) for t in bag.get_dag(dag_id).tasks}
        check(sas == {sa_expected}, f"все задачи {dag_id}: ServiceAccount {sas}")


def test_hook() -> None:
    from kubernetes.client import models as k8s

    from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator, PodMutationHookException

    base = PodGenerator.deserialize_model_file("/opt/airflow/pod_templates/pod_template_file.yaml")

    def override(sa: str, team: str, prefix: str) -> k8s.V1Pod:
        return k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(labels={"airflow-team": team, "vault-client": "true"}),
            spec=k8s.V1PodSpec(
                service_account_name=sa,
                containers=[k8s.V1Container(name="base", env=[k8s.V1EnvVar(name="VAULT_KV_PREFIX", value=prefix)])],
            ),
        )

    def build(dag_id: str, pod_override: k8s.V1Pod | None):
        return PodGenerator.construct_pod(
            dag_id=dag_id, task_id="t", pod_id="test-pod", try_number=1, kube_image="img",
            date=datetime.now(timezone.utc), args=["airflow", "tasks", "run"],
            pod_override_object=pod_override, base_worker_pod=base, namespace="airflow",
            scheduler_job_id="1", run_id="manual__test", with_mutation_hook=True,
        )

    cases = [
        # (описание, dag_id, pod_override, ожидаем отказ)
        ("ai_office с pod_override команды mdm", "ai_office_to_be",
         override("airflow-worker-mdm", "mdm", "mdm"), True),
        ("ai_office: свой ServiceAccount, но VAULT_KV_PREFIX=mdm", "ai_office_to_be",
         override("airflow-worker-ai-office", "ai_office", "mdm"), True),
        ("ai_office без pod_override (ServiceAccount по умолчанию)", "ai_office_to_be", None, True),
        ("mdm с ServiceAccount ai_office", "mdm_to_be",
         override("airflow-worker-ai-office", "ai_office", "ai_office"), True),
        ("ai_office как задаёт политика", "ai_office_to_be",
         override("airflow-worker-ai-office", "ai_office", "ai_office"), False),
        ("mdm как задаёт политика", "mdm_to_be",
         override("airflow-worker-mdm", "mdm", "mdm"), False),
    ]
    for text, dag_id, pod_override, must_fail in cases:
        try:
            pod = build(dag_id, pod_override)
            result = f"под создаётся, ServiceAccount {pod.spec.service_account_name}"
            rejected = False
        except PodMutationHookException as e:
            result = f"отклонён: {e.__cause__}"
            rejected = True
        check(rejected == must_fail, f"{text}: {result}")

    # Под не от KubernetesExecutor (KubernetesPodOperator) с ServiceAccount команды.
    import airflow_local_settings as s

    pod = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="kpo", labels={}),
                    spec=k8s.V1PodSpec(service_account_name="airflow-worker-mdm", containers=[]))
    try:
        s.pod_mutation_hook(pod)
        check(False, "под KubernetesPodOperator с ServiceAccount mdm: создаётся")
    except Exception as e:
        check(True, f"под KubernetesPodOperator с ServiceAccount mdm: отклонён: {e}")


if __name__ == "__main__":
    import logging

    logging.disable(logging.WARNING)
    {"policy": test_policy, "hook": test_hook}[sys.argv[1]]()
    sys.exit(1 if failed else 0)
