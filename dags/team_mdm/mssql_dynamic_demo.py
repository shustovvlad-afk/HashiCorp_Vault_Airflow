"""team_mdm: временная учётка MS SQL из Vault и статическое соединение из KV."""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo"])
def team_mdm_mssql_dynamic_demo():
    @task
    def show_masking():
        from airflow.hooks.base import BaseHook

        http = BaseHook.get_connection("http_team_mdm")
        print("http login:", http.login)
        print("http password:", http.password)  # в логе будет ***

    @task
    def query_mssql():
        from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook

        row = MsSqlHook(mssql_conn_id="mssql_team_mdm").get_first("SELECT SUSER_NAME(), SYSDATETIME()")
        print(f"Подключились как {row[0]} в {row[1]}")

    show_masking() >> query_mssql()


team_mdm_mssql_dynamic_demo()
