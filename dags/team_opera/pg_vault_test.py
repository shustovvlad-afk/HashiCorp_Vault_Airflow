"""team_opera: обычное соединение со статическим пользователем БД, которое хранится в Vault.

Соединение pg_vault_test лежит в Vault (airflow/team_opera/connections/pg_vault_test),
а не в метабазе Airflow. В коде DAG-а нет ни логина, ни пароля: их подставляет
secrets backend воркера team_opera. Пароль в логе маскируется (***).
Подготовка БД: scripts/setup_vault_test_db.sh.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo"])
def team_opera_pg_vault_test():
    @task
    def read_test_value() -> str:
        from airflow.hooks.base import BaseHook
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = BaseHook.get_connection("pg_vault_test")
        print(f"Соединение: {conn.conn_type}://{conn.login}@{conn.host}:{conn.port}/{conn.schema}")
        print("password:", conn.password)  # в логе будет ***

        row = PostgresHook(postgres_conn_id="pg_vault_test").get_first(
            "SELECT value FROM test ORDER BY id LIMIT 1"
        )
        if row is None:
            raise ValueError("таблица vault_test.test пуста")
        print("Значение из vault_test.test:", row[0])
        return row[0]

    read_test_value()


team_opera_pg_vault_test()
