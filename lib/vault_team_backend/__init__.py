"""Secrets backend Airflow для песочницы Vault.

Расширяет штатный ``VaultBackend`` из ``apache-airflow-providers-hashicorp``:

* ``role_id_file`` / ``secret_id_file`` — AppRole-учётка читается из файлов,
  а не лежит в конфиге/переменных окружения Airflow;
* динамические учётки БД — если в секрете соединения есть поле
  ``vault_dynamic_role``, логин и пароль не хранятся в KV, а выдаются
  Database Secrets Engine Vault в момент запроса с коротким TTL.

Пример секрета соединения с динамической учёткой в KV v2 (``airflow/<team>/connections/<conn_id>``)::

    {"conn_type": "postgres", "host": "db", "port": "5432",
     "schema": "postgres", "vault_dynamic_role": "team_opera_pg"}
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

    Файлы перечитываются при каждом обращении к Vault: если role_id/secret_id
    сменились (Vault пересоздан, secret_id перевыпущен), клиент Vault создаётся
    заново. Воркер Celery создаёт backend один раз при старте, поэтому без этого
    он держал бы устаревшие учётные данные до перезапуска.
    """

    def __init__(
        self,
        role_id_file: str | None = None,
        secret_id_file: str | None = None,
        database_mount_point: str = "database",
        **kwargs,
    ):
        self._role_id_file = role_id_file
        self._secret_id_file = secret_id_file
        self._backend_kwargs = kwargs
        self._creds = self._read_creds()
        super().__init__(**self._kwargs_with(self._creds))
        self.database_mount_point = database_mount_point

    def _read_creds(self) -> tuple[str | None, str | None]:
        role_id = _read_file(self._role_id_file) if self._role_id_file else self._backend_kwargs.get("role_id")
        secret_id = (
            _read_file(self._secret_id_file) if self._secret_id_file else self._backend_kwargs.get("secret_id")
        )
        return role_id, secret_id

    def _kwargs_with(self, creds: tuple[str | None, str | None]) -> dict:
        return {**self._backend_kwargs, "role_id": creds[0], "secret_id": creds[1]}

    @property
    def vault_client(self):
        if self._role_id_file or self._secret_id_file:
            creds = self._read_creds()
            if creds != self._creds:
                log.info("Учётные данные AppRole изменились — переподключаюсь к Vault")
                self._creds = creds
                VaultBackend.__init__(self, **self._kwargs_with(creds))
        return self._vault_client

    @vault_client.setter
    def vault_client(self, value):
        self._vault_client = value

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
