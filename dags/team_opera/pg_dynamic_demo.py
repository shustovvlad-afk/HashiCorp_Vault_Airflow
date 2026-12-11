"""team_opera: временная учётка PostgreSQL из Vault и маскирование секретов в логе."""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo"])
def team_opera_pg_dynamic_demo():
    @task
    def show_masking():
        from airflow.hooks.base import BaseHook
        from airflow.models import Variable

        conn = BaseHook.get_connection("pg_team_opera")
        # Логин временный (v-approle-team_ope-...), пароль в логе будет ***.
        print("login:", conn.login)
        print("password:", conn.password)
        print("api_token:", Variable.get("api_token"))

    @task
    def query_postgres():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        row = PostgresHook(postgres_conn_id="pg_team_opera").get_first(
            "SELECT current_user, now(), (SELECT rolvaliduntil FROM pg_roles WHERE rolname = current_user)"
        )
        print(f"Подключились как {row[0]} в {row[1]}; учётка действует до {row[2]}")

    show_masking() >> query_postgres()


team_opera_pg_dynamic_demo()
