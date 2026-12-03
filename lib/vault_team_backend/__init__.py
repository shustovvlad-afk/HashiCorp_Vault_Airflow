"""Secrets backend Airflow для песочницы Vault.

Расширяет штатный ``VaultBackend`` из ``apache-airflow-providers-hashicorp``:

* ``role_id_file`` / ``secret_id_file`` — AppRole-учётка читается из файлов,
  а не лежит в конфиге/переменных окружения Airflow;
* динамические учётки БД — если в секрете соединения есть поле
  ``vault_dynamic_role``, логин и пароль не хранятся в KV, а выдаются
  Database Secrets Engine Vault в момент запроса с коротким TTL.

Пример секрета соединения в KV v2 (``airflow/team_a/connections/pg_team_a``)::

    {"conn_type": "postgres", "host": "db", "port": "5432",
     "schema": "postgres", "vault_dynamic_role": "team_a_pg"}
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import TYPE_CHECKING

from airflow.providers.hashicorp.secrets.vault import VaultBackend

if TYPE_CHECKING:
    from airflow.models.connection import Connection

log = logging.getLogger(__name__)

DYNAMIC_ROLE_FIELD = "vault_dynamic_role"


def _read_file(path: str) -> str:
    return Path(path).read_text(encoding="utf-8").strip()


class TeamVaultBackend(VaultBackend):
    """``VaultBackend`` с AppRole из файлов и динамическими учётками БД.

    :param role_id_file: файл с AppRole role_id.
    :param secret_id_file: файл с AppRole secret_id.
    :param database_mount_point: путь Database Secrets Engine в Vault.
    Остальные параметры — как у ``VaultBackend``.
    """

    def __init__(
        self,
        role_id_file: str | None = None,
        secret_id_file: str | None = None,
        database_mount_point: str = "database",
        **kwargs,
    ):
        if role_id_file and not kwargs.get("role_id"):
            kwargs["role_id"] = _read_file(role_id_file)
        if secret_id_file and not kwargs.get("secret_id"):
            kwargs["secret_id"] = _read_file(secret_id_file)
        super().__init__(**kwargs)
        self.database_mount_point = database_mount_point

    def get_connection(self, conn_id: str) -> Connection | None:
        from airflow.models.connection import Connection

        response = self.get_response(conn_id)
        if response is None:
            return None
        fields = dict(response)

        role = fields.pop(DYNAMIC_ROLE_FIELD, None)
        if role:
            creds = self.vault_client.client.secrets.database.generate_credentials(
                name=role, mount_point=self.database_mount_point
            )
            fields["login"] = creds["data"]["username"]
            fields["password"] = creds["data"]["password"]
            log.info(
                "Vault выдал временную учётку для соединения %s: role=%s, lease_id=%s, ttl=%ss",
                conn_id,
                role,
                creds["lease_id"],
                creds["lease_duration"],
            )

        uri = fields.pop("conn_uri", None)
        if uri and not role:
            return Connection(conn_id, uri=uri)
        # Connection.__init__ сам регистрирует пароль в маскировщике логов.
        return Connection(conn_id, **fields)
