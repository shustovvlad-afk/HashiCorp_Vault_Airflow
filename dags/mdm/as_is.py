"""AS IS (антипример): соединение с паролем лежит в метабазе Airflow.

DAG знает только conn_id ``pg_bi_mdm``. Само соединение (хост, база, логин и пароль)
заведено в Admin -> Connections, то есть в таблице ``connection`` метабазы. Его видит
любой с доступом к Connections в UI или к ``airflow connections get``, а код DAG-а
любой команды может его прочитать. Чтение нигде не фиксируется.

В песочнице ``pg_bi_mdm`` смотрит в базу ``vault_test`` под ``vault_test_user``
(scripts/setup_vault_test_db.sh). В prod это CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner.

TO BE — DAG ``mdm_to_be`` (dags/mdm/to_be.py): conn_id нет, пароль выдаёт Vault.
"""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task

CONN_ID = "pg_bi_mdm"


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "as-is"])
def mdm_as_is():
    @task
    def read_via_conn_id() -> str:
        from airflow.hooks.base import BaseHook
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        conn = BaseHook.get_connection(CONN_ID)
        print(f"Соединение {CONN_ID} из метабазы Airflow: "
              f"{conn.conn_type}://{conn.login}@{conn.host}:{conn.port}/{conn.schema}")
        # В логе будет ***, но пароль лежит в метабазе и доступен коду любого DAG-а:
        # любое преобразование (" ".join(...), [::-1], base64) обходит маскирование.
        print("password:", conn.password)

        row = PostgresHook(postgres_conn_id=CONN_ID).get_first(
            "SELECT value FROM test ORDER BY id LIMIT 1"
        )
        if row is None:
            raise ValueError(f"{conn.schema}.test пуста")
        print(f"Значение из {conn.schema}.test:", row[0])
        return row[0]

    read_via_conn_id()


mdm_as_is()
