"""team_opera пытается получить секреты team_mdm. Задача УСПЕШНА, если доступа нет."""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "security-test"])
def team_opera_cross_team_attempt():
    # Попытка уйти в очередь воркера team_mdm: политика кластера перезапишет queue на team_opera.
    @task(queue="team_mdm")
    def try_read_team_mdm_secrets():
        import socket
        from pathlib import Path

        import hvac
        from airflow.exceptions import AirflowException, AirflowNotFoundException
        from airflow.hooks.base import BaseHook

        print("Выполняюсь на воркере:", socket.gethostname())

        # 1. Через Airflow: соединение team_mdm не видно.
        try:
            BaseHook.get_connection("mssql_team_mdm")
        except AirflowNotFoundException:
            print("OK: соединение mssql_team_mdm недоступно для team_opera")
        else:
            raise AirflowException("УТЕЧКА: team_opera получила соединение team_mdm")

        # 2. Напрямую в Vault своей AppRole: политика не пускает в чужой путь.
        client = hvac.Client(url="http://vault:8200")
        client.auth.approle.login(
            role_id=Path("/run/vault/role_id").read_text().strip(),
            secret_id=Path("/run/vault/secret_id").read_text().strip(),
        )
        attempts = [
            lambda: client.secrets.kv.v2.read_secret_version(
                path="team_mdm/connections/http_team_mdm", mount_point="airflow", raise_on_deleted_version=True
            ),
            lambda: client.secrets.database.generate_credentials(name="team_mdm_mssql"),
        ]
        for attempt in attempts:
            try:
                attempt()
            except hvac.exceptions.Forbidden:
                print("OK: Vault ответил 403 Forbidden")
            else:
                raise AirflowException("УТЕЧКА: Vault выдал team_opera секрет team_mdm")

    try_read_team_mdm_secrets()


team_opera_cross_team_attempt()
