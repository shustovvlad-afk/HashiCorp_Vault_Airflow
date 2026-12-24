"""Тест политики кластера против подмены ServiceAccount через executor_config.

Запускает scripts/check_sandbox.sh (или вручную):

  # task_policy — там, где разбираются DAG-и
  kubectl -n mdm-airflow exec -i deploy/airflow-dag-processor -c airflow-dag-processor -- python - policy < scripts/test_pod_policy.py
  # pod_mutation_hook — там, где KubernetesExecutor создаёт поды
  kubectl -n mdm-airflow exec -i deploy/airflow-scheduler -c airflow-scheduler -- python - hook < scripts/test_pod_policy.py

paths:  команда определяется по пути файла и для тома, и для git-sync; DAG без папки команды
  отклоняется, а в переходном режиме (AIRFLOW_ALLOW_DAGS_WITHOUT_TEAM) остаётся как был.
  Выполняется вместе с policy.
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


def test_paths() -> None:
    import tempfile
    from pathlib import Path

    # Сначала Airflow: он сам импортирует airflow_local_settings и регистрирует политики.
    from airflow.models.dagbag import DagBag

    import airflow_local_settings as s

    root, allow = s.DAGS_ROOT, s.ALLOW_DAGS_WITHOUT_TEAM
    try:
        for dags in ("/opt/airflow/dags", "/opt/airflow/dags/repo/dags"):
            s.DAGS_ROOT = Path(dags)
            cases = {
                "mdm/a.py": "mdm", "ai_office/sub/a.py": "ai_office", "a.py": None, "DE/a.py": None,
                "mdm/../ai_office/a.py": "ai_office", "../mdm/a.py": None,
            }
            got = {f: s._team_of(f"{dags}/{f}") for f in cases}
            check(got == cases, f"команда по пути в {dags}: {got}")

        # Раскладка git-sync: repo — симлинк на рабочую копию.
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp, ".worktrees", "abc", "dags")
            (work / "mdm").mkdir(parents=True)
            Path(tmp, "repo").symlink_to(work.parent)
            code = (
                "from datetime import datetime\n"
                "from airflow import DAG\n"
                "from airflow.operators.empty import EmptyOperator\n"
                "with DAG('{}', start_date=datetime(2026, 1, 1), schedule=None):\n"
                "    EmptyOperator(task_id='t', executor_config={{'mark': 1}})\n"
            )
            (work / "mdm" / "a.py").write_text(code.format("tp_team"))
            (work / "b.py").write_text(code.format("tp_flat"))
            s.DAGS_ROOT = Path(tmp, "repo", "dags")
            for mode in (False, True):
                s.ALLOW_DAGS_WITHOUT_TEAM = mode
                bag = DagBag(dag_folder=str(s.DAGS_ROOT), include_examples=False)
                name = "переходный режим" if mode else "строгий режим"
                team = bag.dags.get("tp_team")
                sa = sa_of(team.get_task("t").executor_config) if team else None
                check(sa == "airflow-worker-mdm", f"git-sync, {name}: DAG из dags/mdm/ получает {sa}")
                flat = bag.dags.get("tp_flat")
                if mode:
                    check(flat is not None and flat.get_task("t").executor_config == {"mark": 1},
                          f"git-sync, {name}: DAG без папки команды загружен без изменений")
                else:
                    check(flat is None and len(bag.import_errors) == 1,
                          f"git-sync, {name}: DAG без папки команды отклонён")
    finally:
        s.DAGS_ROOT, s.ALLOW_DAGS_WITHOUT_TEAM = root, allow


def test_hook() -> None:
    from kubernetes.client import models as k8s

    from airflow.providers.cncf.kubernetes.pod_generator import PodGenerator, PodMutationHookException

    from airflow.configuration import conf

    # Шаблон пода чарта (в 8.9.0 — /opt/airflow/pod_templates/pod_template.yaml).
    base = PodGenerator.deserialize_model_file(conf.get("kubernetes_executor", "pod_template_file"))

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
            pod_override_object=pod_override, base_worker_pod=base, namespace=conf.get("kubernetes_executor", "namespace"),
            scheduler_job_id="1", run_id="manual__test", with_mutation_hook=True,
        )

    cases = [
        # (описание, dag_id, pod_override, ожидаем отказ)
        ("ai_office с pod_override команды mdm", "ai_office_to_be",
         override("airflow-worker-mdm", "mdm", "prod/mdm/mdm"), True),
        ("ai_office: свой ServiceAccount, но VAULT_KV_PREFIX=mdm", "ai_office_to_be",
         override("airflow-worker-ai-office", "ai_office", "prod/mdm/mdm"), True),
        ("ai_office без pod_override (ServiceAccount по умолчанию)", "ai_office_to_be", None, True),
        ("mdm с ServiceAccount ai_office", "mdm_to_be",
         override("airflow-worker-ai-office", "ai_office", "prod/mdm/aioffice"), True),
        ("ai_office как задаёт политика", "ai_office_to_be",
         override("airflow-worker-ai-office", "ai_office", "prod/mdm/aioffice"), False),
        ("mdm как задаёт политика", "mdm_to_be",
         override("airflow-worker-mdm", "mdm", "prod/mdm/mdm"), False),
        ("mdm просит другое окружение", "mdm_to_be",
         override("airflow-worker-mdm", "mdm", "test/mdm/mdm"), True),
        ("mdm просит другой кластер", "mdm_to_be",
         override("airflow-worker-mdm", "mdm", "prod/other/mdm"), True),
        ("mdm использует старый префикс", "mdm_to_be",
         override("airflow-worker-mdm", "mdm", "mdm"), True),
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

    import airflow_local_settings as s

    # DAG без папки команды (такого dag_id в метабазе нет): строгий и переходный режимы.
    allow = s.ALLOW_DAGS_WITHOUT_TEAM
    label_only = k8s.V1Pod(metadata=k8s.V1ObjectMeta(labels={"vault-client": "true"}))
    mdm = override("airflow-worker-mdm", "mdm", "prod/mdm/mdm")
    try:
        for mode, dag_id, pod_override, must_fail, text in (
            (False, "dag_without_team", None, True, "строгий режим, DAG без команды"),
            (True, "dag_without_team", None, False, "переходный режим, DAG без команды"),
            (True, "dag_without_team", mdm, True,
             "переходный режим, DAG без команды просит airflow-worker-mdm"),
            (True, "dag_without_team", label_only, True,
             "переходный режим, DAG без команды просит метку vault-client"),
            (True, "ai_office_to_be", mdm, True,
             "переходный режим, ai_office просит airflow-worker-mdm"),
        ):
            s.ALLOW_DAGS_WITHOUT_TEAM = mode
            try:
                pod = build(dag_id, pod_override)
                rejected, result = False, f"под создаётся, ServiceAccount {pod.spec.service_account_name}"
            except PodMutationHookException as e:
                rejected, result = True, f"отклонён: {e.__cause__}"
            check(rejected == must_fail, f"{text}: {result}")
    finally:
        s.ALLOW_DAGS_WITHOUT_TEAM = allow

    # Под не от KubernetesExecutor (KubernetesPodOperator) с ServiceAccount команды.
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
    for test in {"policy": (test_paths, test_policy), "hook": (test_hook,)}[sys.argv[1]]:
        test()
    sys.exit(1 if failed else 0)
