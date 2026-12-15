"""mdm: читает свою таблицу в PostgreSQL. Пароль DAG не знает — его выдаёт Vault.

DAG указывает только сервер, базу и учётку. Модуль vault_db берёт пароль из
Vault (airflow/mdm/<сервер>/<база>/<учётка>) и отдаёт готовый PostgresHook.
В метабазе, конфиге и UI Airflow этого соединения нет.
Подготовка БД: scripts/setup_team_tables.sh; секрет в Vault пишет vault-init.

Задача check_isolation УСПЕШНА, если Vault не отдаёт ни чужие секреты,
ни незаведённые учётки.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

SERVER = "host.docker.internal"  # имя сервера PostgreSQL (в песочнице — хост с Docker)
DATABASE = "bi_teams"
LOGIN = "mdm_reader"
TABLE = "mdm.mdm_data"


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "vault"])
def mdm_pg_own_table():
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

        # 2. Своей AppRole напрямую в чужую папку: политика mdm пускает только в airflow/mdm/*.
        client = hvac.Client(url="http://vault:8200")
        client.auth.approle.login(
            role_id=Path("/run/vault/role_id").read_text().strip(),
            secret_id=Path("/run/vault/secret_id").read_text().strip(),
        )
        for path in ("other_team/any/db/user", "mdm"):
            try:
                client.secrets.kv.v2.read_secret_version(
                    path=path, mount_point="airflow", raise_on_deleted_version=True
                )
            except hvac.exceptions.Forbidden:
                print(f"OK: airflow/{path}: Vault ответил 403 Forbidden")
            except hvac.exceptions.InvalidPath:
                print(f"OK: airflow/{path}: секрета нет")
            else:
                raise AirflowException(f"УТЕЧКА: прочитан airflow/{path}")
        try:
            client.secrets.kv.v2.list_secrets(path="", mount_point="airflow")
        except hvac.exceptions.Forbidden:
            print("OK: список секретов airflow/: 403 Forbidden")
        else:
            raise AirflowException("УТЕЧКА: воркер видит список всех секретов airflow/")

    read_own_table() >> check_isolation()


mdm_pg_own_table()
