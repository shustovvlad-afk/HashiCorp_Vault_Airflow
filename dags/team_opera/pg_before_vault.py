"""АНТИПРИМЕР «как было до Vault»: соединение с паролем лежит в метабазе Airflow.

Соединение pg_vault_test_metastore заведено в Admin -> Connections (таблица
connection). Его видит любой с доступом к Connections в UI или к
`airflow connections get`, а код любого DAG-а может его прочитать.
Сравните с team_opera_pg_vault_test: там то же подключение хранится в Vault.
Порядок поиска соединения в Airflow: secrets backend (Vault) -> env -> метабаза.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "before-vault"])
def team_opera_pg_before_vault():
    @task
    def read_test_value() -> str:
        from airflow.hooks.base import BaseHook
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = BaseHook.get_connection("pg_vault_test_metastore")
        print(f"Соединение из метабазы Airflow: {conn.conn_type}://{conn.login}@{conn.host}:{conn.port}/{conn.schema}")
        print("password:", conn.password)  # маскируется, но сам пароль лежит в метабазе

        row = PostgresHook(postgres_conn_id="pg_vault_test_metastore").get_first(
            "SELECT value FROM test ORDER BY id LIMIT 1"
        )
        if row is None:
            raise ValueError("таблица vault_test.test пуста")
        print("Значение из vault_test.test:", row[0])
        return row[0]

    read_test_value()


team_opera_pg_before_vault()
