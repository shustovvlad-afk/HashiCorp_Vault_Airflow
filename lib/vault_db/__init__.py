"""Подключение DAG-ов к базам данных через Vault.

DAG знает только сервер, базу и учётку. Пароль модуль берёт из Vault в момент
вызова и отдаёт готовый hook; в метабазу, конфиг и UI Airflow пароль не попадает::

    from vault_db import postgres_hook

    hook = postgres_hook(server="pg-prod-01", database="bi_teams", login="mdm_reader")
    hook.get_first("SELECT 1")

Где лежит секрет (KV v2, mount ``airflow``)::

    airflow/<команда>/<сервер>/<база>/<учётка>
        password   обязательно
        port       необязательно (по умолчанию 5432)
        conn_type  необязательно (по умолчанию postgres)

Команду (``mdm``) задаёт не DAG, а воркер: переменная окружения ``VAULT_KV_PREFIX``.
В Vault воркер входит по своей AppRole (файлы ``role_id``/``secret_id``); политика
пускает его только в ``airflow/<команда>/*``. Каждое чтение пишется в аудит Vault.

Пароль регистрируется в маскировщике логов Airflow: ``print(password)`` даст ``***``.
Код задачи выполняется в том же процессе, поэтому полностью спрятать пароль от
автора DAG-а нельзя. Защита: доступ только к секретам своей команды, привязка
AppRole к IP воркера, аудит чтений и регулярная смена паролей.

Настройки воркера (переменные окружения):

* ``VAULT_ADDR`` — адрес Vault (по умолчанию ``http://vault:8200``);
* ``VAULT_ROLE_ID_FILE`` / ``VAULT_SECRET_ID_FILE`` — файлы AppRole
  (по умолчанию ``/run/vault/role_id`` и ``/run/vault/secret_id``);
* ``VAULT_KV_MOUNT`` — mount KV v2 (по умолчанию ``airflow``);
* ``VAULT_KV_PREFIX`` — папка команды в KV (обязательно, например ``mdm``).
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from airflow.models.connection import Connection
    from airflow.providers.postgres.hooks.postgres import PostgresHook

__all__ = ["postgres_hook", "VaultDbError", "SecretNotFound"]

_PART = re.compile(r"^[A-Za-z0-9_.:@-]+$")
_DEFAULT_PORTS = {"postgres": 5432}


class VaultDbError(RuntimeError):
    """Не удалось получить доступ к базе через Vault."""


class SecretNotFound(VaultDbError):
    """В Vault нет секрета для этой тройки сервер/база/учётка."""


def postgres_hook(server: str, database: str, login: str) -> PostgresHook:
    """``PostgresHook`` к ``database`` на ``server`` под учёткой ``login``.

    Пароль берётся из Vault: ``airflow/<команда>/<server>/<database>/<login>``.
    """
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conn = _connection(server, database, login, expected_type="postgres")
    return PostgresHook(connection=conn)


def _connection(server: str, database: str, login: str, expected_type: str) -> Connection:
    from airflow.models.connection import Connection

    for name, value in (("server", server), ("database", database), ("login", login)):
        if not value or not _PART.match(value) or value in (".", ".."):
            raise ValueError(f"{name}: недопустимое значение {value!r}")

    path = f"{_prefix()}/{server}/{database}/{login}"
    data = _read_secret(path)

    conn_type = data.get("conn_type", expected_type)
    if conn_type != expected_type:
        raise VaultDbError(f"секрет {path}: conn_type={conn_type}, а нужен {expected_type}")
    if not data.get("password"):
        raise VaultDbError(f"секрет {path}: нет поля password")

    # Connection сам регистрирует пароль в маскировщике логов Airflow.
    return Connection(
        conn_id=f"{server}/{database}/{login}",
        conn_type=conn_type,
        host=server,
        port=int(data.get("port") or _DEFAULT_PORTS.get(conn_type, 0)) or None,
        schema=database,
        login=login,
        password=data["password"],
    )


def _prefix() -> str:
    prefix = os.environ.get("VAULT_KV_PREFIX", "").strip("/")
    if not prefix:
        raise VaultDbError("на воркере не задан VAULT_KV_PREFIX (папка команды в Vault)")
    return prefix


def _read_secret(path: str) -> dict:
    import hvac
    from hvac.exceptions import Forbidden, InvalidPath

    mount = os.environ.get("VAULT_KV_MOUNT", "airflow")
    client = hvac.Client(url=os.environ.get("VAULT_ADDR", "http://vault:8200"))
    try:
        client.auth.approle.login(
            role_id=_read_file("VAULT_ROLE_ID_FILE", "/run/vault/role_id"),
            secret_id=_read_file("VAULT_SECRET_ID_FILE", "/run/vault/secret_id"),
        )
        resp = client.secrets.kv.v2.read_secret_version(
            path=path, mount_point=mount, raise_on_deleted_version=True
        )
    except InvalidPath:
        raise SecretNotFound(f"в Vault нет секрета {mount}/{path}") from None
    except Forbidden:
        raise VaultDbError(f"Vault: нет доступа к {mount}/{path}") from None
    finally:
        # Токен живёт только на время вызова.
        if client.token:
            try:
                client.auth.token.revoke_self()
            except Exception:  # noqa: BLE001 — токен и так истечёт по TTL
                pass
    return resp["data"]["data"]


def _read_file(env: str, default: str) -> str:
    path = Path(os.environ.get(env, default))
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError as e:
        raise VaultDbError(f"не прочитать {path} ({env}): {e.strerror}") from None
