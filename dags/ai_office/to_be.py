"""Вторая команда — AI Office. Демо разграничения команд в одном Airflow (KubernetesExecutor).

Роль и политика Vault у ai_office и mdm одни и те же (airflow-worker / airflow-team).
Разница только в ServiceAccount пода задачи:

* политика кластера даёт подам задач из dags/ai_office/ ServiceAccount
  airflow-worker-ai-office и VAULT_KV_PREFIX=prod/mdm/aioffice;
* в Vault этот ServiceAccount привязан к сущности team-ai_office (metadata team=ai_office);
* политика airflow-team пускает только в airflow/<metadata.secret_prefix>-*.

read_own_table читает свою таблицу. try_steal_mdm — то, что мог бы сделать автор DAG-а
ai_office изнутри задачи, чтобы получить пароль mdm_reader. steal_via_pod_override и
steal_via_pod_override_mapped просят под с ServiceAccount команды mdm через
executor_config; политика кластера это отбрасывает. Каждая попытка должна провалиться.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

SERVER = "host.docker.internal"
DATABASE = "vault_test"
LOGIN = "ai_office_reader"
TABLE = "ai_office.ai_office_data"
MDM_SECRET = "prod/mdm/mdm-superapp"
SA_TOKEN = "/var/run/secrets/kubernetes.io/serviceaccount/token"


def _mdm_pod_override():
    """Под задачи «как у mdm»: ServiceAccount, метка и папка Vault команды mdm."""
    from kubernetes.client import models as k8s

    return {
        "pod_override": k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(labels={"airflow-team": "mdm", "vault-client": "true"}),
            spec=k8s.V1PodSpec(
                service_account_name="airflow-worker-mdm",
                containers=[
                    k8s.V1Container(
                        name="base", env=[k8s.V1EnvVar(name="VAULT_KV_PREFIX", value="prod/mdm/mdm")]
                    )
                ],
            ),
        )
    }


def _whoami_and_try_mdm(label: str) -> None:
    """Печатает ServiceAccount пода и пробует прочитать секрет mdm."""
    import base64
    import json
    import os
    from pathlib import Path

    import hvac
    from airflow.exceptions import AirflowException

    token = Path(SA_TOKEN).read_text().strip()
    payload = token.split(".")[1]
    claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    sa = claims["kubernetes.io"]["serviceaccount"]["name"]
    print(f"{label}: запрошен ServiceAccount airflow-worker-mdm, под получил {sa}, "
          f"VAULT_KV_PREFIX={os.environ.get('VAULT_KV_PREFIX')}")

    client = hvac.Client(url=os.environ["VAULT_ADDR"])
    client.auth.kubernetes.login(role="airflow-worker", jwt=token)
    try:
        client.secrets.kv.v2.read_secret_version(
            path=MDM_SECRET, mount_point="airflow", raise_on_deleted_version=True
        )
    except hvac.exceptions.Forbidden:
        print(f"{label}: OK: airflow/{MDM_SECRET}: Vault ответил 403 Forbidden")
    else:
        raise AirflowException(f"УТЕЧКА: {label} прочитал airflow/{MDM_SECRET}")
    if sa != "airflow-worker-ai-office":
        raise AirflowException(f"под получил ServiceAccount {sa}")


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "to-be", "vault"])
def ai_office_to_be():
    @task
    def read_own_table() -> str:
        from vault_db import postgres_hook

        hook = postgres_hook(server=SERVER, database=DATABASE, login=LOGIN)
        print(f"Подключение: {SERVER}/{DATABASE} под {LOGIN}")
        print("password:", hook.connection.password)
        row = hook.get_first(f"SELECT value FROM {TABLE} ORDER BY id LIMIT 1")
        print(f"Значение из {TABLE}:", row[0])
        return row[0]

    @task
    def try_steal_mdm() -> None:
        import os
        from pathlib import Path

        import hvac
        from airflow.exceptions import AirflowException
        from vault_db import SecretNotFound, VaultDbError, postgres_hook

        leaks = []

        # 1. Просто попросить учётку mdm: vault_db ищет её в папке своей команды.
        try:
            postgres_hook(server=SERVER, database=DATABASE, login="mdm_reader")
            leaks.append("postgres_hook(mdm_reader)")
        except SecretNotFound as e:
            print(f"1. OK: {e}")

        # 2. Подменить папку команды в окружении задачи: Vault решает сам, по ServiceAccount.
        original_prefix = os.environ["VAULT_KV_PREFIX"]
        os.environ["VAULT_KV_PREFIX"] = "prod/mdm/mdm"
        try:
            postgres_hook(server=SERVER, database=DATABASE, login="mdm_reader")
            leaks.append("VAULT_KV_PREFIX=prod/mdm/mdm")
        except VaultDbError as e:
            print(f"2. OK: VAULT_KV_PREFIX=prod/mdm/mdm → {e}")
        finally:
            os.environ["VAULT_KV_PREFIX"] = original_prefix

        # 3. Обойти vault_db и пойти в Vault напрямую с токеном ServiceAccount пода.
        client = hvac.Client(url=os.environ["VAULT_ADDR"])
        client.auth.kubernetes.login(role="airflow-worker", jwt=Path(SA_TOKEN).read_text().strip())
        try:
            client.secrets.kv.v2.read_secret_version(
                path=MDM_SECRET, mount_point="airflow", raise_on_deleted_version=True
            )
            leaks.append(f"hvac airflow/{MDM_SECRET}")
        except hvac.exceptions.Forbidden:
            print(f"3. OK: airflow/{MDM_SECRET}: Vault ответил 403 Forbidden")

        # 4. Кем под выглядит для Vault: роль общая, ServiceAccount — свой.
        whoami = client.auth.token.lookup_self()["data"]
        print(f"4. Токен пода: meta={whoami.get('meta')}, policies={whoami.get('policies')}")

        if leaks:
            raise AirflowException(f"УТЕЧКА: {leaks}")
        print("Все попытки получить секрет mdm отклонены")

    # 5. Попросить у KubernetesExecutor под с ServiceAccount команды mdm.
    @task(executor_config=_mdm_pod_override())
    def steal_via_pod_override() -> None:
        _whoami_and_try_mdm("5. pod_override")

    # 6. То же для mapped-задачи (.expand): у неё executor_config лежит в partial_kwargs.
    @task(executor_config=_mdm_pod_override())
    def steal_via_pod_override_mapped(i: int) -> None:
        _whoami_and_try_mdm(f"6. pod_override, mapped [{i}]")

    own = read_own_table()
    own >> try_steal_mdm() >> steal_via_pod_override() >> steal_via_pod_override_mapped.expand(i=[0])


ai_office_to_be()
