"""team_a пытается получить секреты team_b. Задача УСПЕШНА, если доступа нет."""

from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task


@dag(schedule=None, start_date=datetime(2025, 1, 1), catchup=False, tags=["demo", "security-test"])
def team_a_cross_team_attempt():
    # Попытка уйти в очередь воркера team_b: политика кластера перезапишет queue на team_a.
    @task(queue="team_b")
    def try_read_team_b_secrets():
        import socket
        from pathlib import Path

        import hvac
        from airflow.exceptions import AirflowException, AirflowNotFoundException
        from airflow.hooks.base import BaseHook

        print("Выполняюсь на воркере:", socket.gethostname())

        # 1. Через Airflow: соединение team_b не видно.
        try:
            BaseHook.get_connection("mssql_team_b")
        except AirflowNotFoundException:
            print("OK: соединение mssql_team_b недоступно для team_a")
        else:
            raise AirflowException("УТЕЧКА: team_a получила соединение team_b")

        # 2. Напрямую в Vault своей AppRole: политика не пускает в чужой путь.
        client = hvac.Client(url="http://vault:8200")
        client.auth.approle.login(
            role_id=Path("/run/vault/role_id").read_text().strip(),
            secret_id=Path("/run/vault/secret_id").read_text().strip(),
        )
        attempts = [
            lambda: client.secrets.kv.v2.read_secret_version(
                path="team_b/connections/http_team_b", mount_point="airflow", raise_on_deleted_version=True
            ),
            lambda: client.secrets.database.generate_credentials(name="team_b_mssql"),
        ]
        for attempt in attempts:
            try:
                attempt()
            except hvac.exceptions.Forbidden:
                print("OK: Vault ответил 403 Forbidden")
            else:
                raise AirflowException("УТЕЧКА: Vault выдал team_a секрет team_b")

    try_read_team_b_secrets()


team_a_cross_team_attempt()
