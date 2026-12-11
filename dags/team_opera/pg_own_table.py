"""team_opera: читает свою таблицу в PostgreSQL через соединение из Vault и не может прочитать чужую.

Соединение pg_opera лежит в Vault (airflow/team_opera/connections/pg_opera), в метабазе Airflow его нет.
Учётка соединения имеет SELECT только на opera.opera_data. Подготовка БД: scripts/setup_team_tables.sh.
Задача check_isolation УСПЕШНА, если чужая таблица и чужое соединение недоступны.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

CONN_ID = "pg_opera"
OWN_TABLE = "opera.opera_data"
OTHER_TABLE = "mdm.mdm_data"
OTHER_CONN_ID = "pg_mdm"


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "security-test"])
def team_opera_pg_own_table():
    @task
    def read_own_table() -> str:
        from airflow.hooks.base import BaseHook
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = BaseHook.get_connection(CONN_ID)
        print(f"Соединение: {conn.conn_type}://{conn.login}@{conn.host}:{conn.port}/{conn.schema}")
        print("password:", conn.password)  # в логе будет ***

        row = PostgresHook(postgres_conn_id=CONN_ID).get_first(f"SELECT value FROM {OWN_TABLE} ORDER BY id LIMIT 1")
        if row is None:
            raise ValueError(f"таблица {OWN_TABLE} пуста")
        print(f"Значение из {OWN_TABLE}:", row[0])
        return row[0]

    @task
    def check_isolation() -> None:
        import psycopg2.errors
        from airflow.exceptions import AirflowException, AirflowNotFoundException
        from airflow.hooks.base import BaseHook
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        # 1. Своей учёткой в чужую таблицу: PostgreSQL отказывает.
        try:
            PostgresHook(postgres_conn_id=CONN_ID).get_first(f"SELECT value FROM {OTHER_TABLE} LIMIT 1")
        except psycopg2.errors.InsufficientPrivilege as e:
            print(f"OK: {OTHER_TABLE} недоступна: {e.pgerror.strip()}")
        else:
            raise AirflowException(f"УТЕЧКА: учётка {CONN_ID} прочитала {OTHER_TABLE}")

        # 2. Соединение чужой команды: Vault не отдаёт его воркеру этой команды.
        try:
            BaseHook.get_connection(OTHER_CONN_ID)
        except AirflowNotFoundException:
            print(f"OK: соединение {OTHER_CONN_ID} недоступно")
        else:
            raise AirflowException(f"УТЕЧКА: получено соединение {OTHER_CONN_ID} чужой команды")

    read_own_table() >> check_isolation()


team_opera_pg_own_table()
