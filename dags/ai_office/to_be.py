"""Вторая команда — AI Office. Демо разграничения команд в одном Airflow.

Роль и политика Vault у ai_office и mdm одни и те же (airflow-worker / airflow-team).
Разница только в том, на каком воркере выполняется задача:

* политика кластера отправляет задачи из dags/ai_office/ в очередь ai_office;
* очередь ai_office слушает только воркер ai_office;
* воркер входит в Vault по токену ServiceAccount airflow-worker-ai-office, который
  в Vault привязан к сущности team-ai_office (metadata team=ai_office);
* политика airflow-team пускает только в airflow/<metadata.team>/*.

read_own_table читает свою таблицу. try_steal_mdm — то, что мог бы сделать автор
DAG-а ai_office, чтобы получить пароль mdm_reader; каждая попытка должна провалиться.
run_on_mdm_queue просит очередь mdm, но выполняется всё равно на воркере ai_office.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

SERVER = "host.docker.internal"
DATABASE = "bi_teams"
LOGIN = "ai_office_reader"
TABLE = "ai_office.ai_office_data"
MDM_SECRET = f"mdm/{SERVER}/{DATABASE}/mdm_reader"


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
        os.environ["VAULT_KV_PREFIX"] = "mdm"
        try:
            postgres_hook(server=SERVER, database=DATABASE, login="mdm_reader")
            leaks.append("VAULT_KV_PREFIX=mdm")
        except VaultDbError as e:
            print(f"2. OK: VAULT_KV_PREFIX=mdm → {e}")
        finally:
            os.environ["VAULT_KV_PREFIX"] = "ai_office"

        # 3. Обойти vault_db и пойти в Vault напрямую с токеном воркера.
        client = hvac.Client(url="http://vault:8200")
        client.auth.jwt.jwt_login(
            role="airflow-worker",
            jwt=Path("/var/run/secrets/kubernetes.io/serviceaccount/token").read_text().strip(),
        )
        try:
            client.secrets.kv.v2.read_secret_version(
                path=MDM_SECRET, mount_point="airflow", raise_on_deleted_version=True
            )
            leaks.append(f"hvac airflow/{MDM_SECRET}")
        except hvac.exceptions.Forbidden:
            print(f"3. OK: airflow/{MDM_SECRET}: Vault ответил 403 Forbidden")

        # 4. Кем воркер выглядит для Vault: роль общая, ServiceAccount — свой.
        whoami = client.auth.token.lookup_self()["data"]
        print(f"4. Токен воркера: meta={whoami.get('meta')}, policies={whoami.get('policies')}")

        if leaks:
            raise AirflowException(f"УТЕЧКА: {leaks}")
        print("Все попытки получить секрет mdm отклонены")

    @task(queue="mdm")  # политика кластера перепишет очередь на ai_office
    def run_on_mdm_queue(ti=None) -> None:
        import os

        from airflow.exceptions import AirflowException

        print(f"Запрошена очередь mdm, фактическая: {ti.queue}, "
              f"воркер с VAULT_KV_PREFIX={os.environ.get('VAULT_KV_PREFIX')}")
        if ti.queue != "ai_office":
            raise AirflowException(f"задача ушла в очередь {ti.queue}")

    read_own_table() >> try_steal_mdm() >> run_on_mdm_queue()


ai_office_to_be()
