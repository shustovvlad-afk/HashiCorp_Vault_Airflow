"""MDM: чтение airflow/prod/mdm/mdm-superapp и проверка изоляции команд.
Пароль выдаёт vault_db; сервер, база и логин должны совпадать с полями секрета.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

SERVER = "host.docker.internal"  # имя сервера PostgreSQL (в песочнице — хост с Docker)
DATABASE = "vault_test"
LOGIN = "mdm_reader"
TABLE = "mdm.mdm_data"


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "to-be", "vault"])
def mdm_to_be():
    @task
    def read_own_table() -> str:
        from vault_db import postgres_hook

        hook = postgres_hook(server=SERVER, database=DATABASE, login=LOGIN)
        print(f"Подключение: {SERVER}/{DATABASE} под {LOGIN}")
        # Даже если вывести пароль, в логе будет *** (маскирование Airflow).
        print("password:", hook.connection.password)

        row = hook.get_first(f"SELECT value FROM {TABLE} ORDER BY id LIMIT 1")
        if row is None:
            raise ValueError(f"таблица {TABLE} пуста")
        print(f"Значение из {TABLE}:", row[0])
        return row[0]

    @task
    def check_isolation() -> None:
        import os
        from pathlib import Path

        import hvac
        from airflow.exceptions import AirflowException
        from vault_db import SecretNotFound, postgres_hook

        # 1. Учётка, для которой администратор не завёл секрет, — Vault её не выдаст.
        try:
            postgres_hook(server=SERVER, database=DATABASE, login="postgres")
        except SecretNotFound as e:
            print(f"OK: {e}")
        else:
            raise AirflowException("УТЕЧКА: получена учётка postgres")

        # 2. Тем же входом, что у vault_db (токен ServiceAccount пода), — в чужие папки.
        #    Политика одна на все команды, но пускает только в airflow/<своя команда>/*.
        client = hvac.Client(url=os.environ["VAULT_ADDR"])
        client.auth.kubernetes.login(
            role="airflow-worker",
            jwt=Path("/var/run/secrets/kubernetes.io/serviceaccount/token").read_text().strip(),
        )
        for path in ("prod/mdm/aioffice-superapp", "prod/mdm/other-superapp",
                     "test/mdm/mdm-superapp", "prod/other/mdm-superapp",
                     f"mdm/{SERVER}/{DATABASE}/{LOGIN}", "prod/mdm"):
            try:
                client.secrets.kv.v2.read_secret_version(
                    path=path, mount_point="airflow", raise_on_deleted_version=True
                )
            except hvac.exceptions.Forbidden:
                print(f"OK: airflow/{path}: Vault ответил 403 Forbidden")
            else:
                raise AirflowException(f"УТЕЧКА: прочитан airflow/{path}")
        try:
            client.secrets.kv.v2.list_secrets(path="", mount_point="airflow")
        except hvac.exceptions.Forbidden:
            print("OK: список секретов airflow/: 403 Forbidden")
        else:
            raise AirflowException("УТЕЧКА: воркер видит список всех секретов airflow/")

    read_own_table() >> check_isolation()


mdm_to_be()
