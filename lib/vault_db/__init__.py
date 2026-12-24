"""Подключение DAG-ов к PostgreSQL через именованные секреты Vault KV v2.

Формат: airflow/<окружение>/<кластер>/<секрет команды>.
Рабочие секреты: airflow/prod/mdm/mdm-superapp и airflow/prod/mdm/aioffice-superapp.
Поля: host, database, login, password, port, conn_type.

    postgres_hook(server="host.docker.internal", database="vault_test", login="mdm_reader")

По умолчанию secret_name="superapp". Для демонстрационного секрета MDM:
    postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01",
                  login="svc_ddaa_owner", secret_name="datamart")

VAULT_KV_PREFIX задаёт политика кластера: prod/mdm/mdm или prod/mdm/aioffice.
Путь = <VAULT_KV_PREFIX>-<secret_name>. Права Vault определяются metadata.secret_prefix
сущности ServiceAccount, а не окружением задачи. Роль и политики общие для всех команд.
Модуль сверяет host/database/login, создаёт Connection в памяти и отзывает токен Vault.
Connection регистрирует пароль в маскировщике. Код задачи всё равно имеет доступ к паролю.

Настройки: VAULT_ADDR (http://vault.vault.svc:8200), VAULT_CACERT (системный CA по умолчанию),
VAULT_KV_MOUNT (airflow), VAULT_KV_PREFIX (обязательно), VAULT_AUTH_METHOD (kubernetes/jwt),
VAULT_AUTH_ROLE (airflow-worker), VAULT_AUTH_MOUNT (имя метода), VAULT_SA_TOKEN_FILE
(/var/run/secrets/kubernetes.io/serviceaccount/token). Kubernetes auth использует TokenReview.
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


def postgres_hook(server: str, database: str, login: str, *, secret_name: str = "superapp") -> PostgresHook:
    """``PostgresHook`` к ``database`` на ``server`` под учёткой ``login``.

    Пароль берётся из Vault: ``airflow/<VAULT_KV_PREFIX>-<secret_name>``.
    """
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conn = _connection(server, database, login, expected_type="postgres", secret_name=secret_name)
    return PostgresHook(connection=conn)


def _connection(server: str, database: str, login: str, expected_type: str,
                secret_name: str = "superapp") -> Connection:
    from airflow.models.connection import Connection

    for name, value in (("server", server), ("database", database), ("login", login)):
        if not value or not _PART.match(value) or value in (".", ".."):
            raise ValueError(f"{name}: недопустимое значение {value!r}")

    path = secret_path(secret_name)
    data = _read_secret(path)

    # Не отправлять пароль на произвольный сервер или под другой учёткой.
    if (data.get("host"), data.get("database"), data.get("login")) != (server, database, login):
        raise SecretNotFound(f"секрет {path} не соответствует подключению {server}/{database}/{login}")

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
        raise VaultDbError("не задан VAULT_KV_PREFIX (папка команды в Vault; ставит политика кластера)")
    return prefix


def secret_path(secret_name: str = "superapp") -> str:
    """KV v2 path без mount: prod/mdm/mdm-superapp или prod/mdm/aioffice-superapp."""
    prefix = _prefix()
    parts = prefix.split("/")
    if len(parts) != 3 or any(not _PART.fullmatch(p) or p in (".", "..") for p in parts):
        raise VaultDbError("VAULT_KV_PREFIX должен иметь формат <окружение>/<кластер>/<префикс команды>")
    if not secret_name or not _PART.fullmatch(secret_name) or secret_name in (".", ".."):
        raise ValueError("secret_name: недопустимое имя секрета")
    return f"{prefix}-{secret_name}"


def _read_secret(path: str) -> dict:
    import hvac
    from hvac.exceptions import Forbidden, InvalidPath

    mount = os.environ.get("VAULT_KV_MOUNT", "airflow")
    client = hvac.Client(
        url=os.environ.get("VAULT_ADDR", "http://vault.vault.svc:8200"),
        verify=os.environ.get("VAULT_CACERT") or True,
    )
    try:
        _login(client)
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


def _login(client) -> None:
    method = os.environ.get("VAULT_AUTH_METHOD", "kubernetes").strip().lower()
    if method not in ("jwt", "kubernetes"):
        raise VaultDbError(f"VAULT_AUTH_METHOD={method!r}: поддерживаются kubernetes и jwt")
    role = os.environ.get("VAULT_AUTH_ROLE", "airflow-worker").strip()
    mount = os.environ.get("VAULT_AUTH_MOUNT", method).strip()
    token = _read_file("VAULT_SA_TOKEN_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/token")
    if method == "jwt":
        client.auth.jwt.jwt_login(role=role, jwt=token, path=mount)
    else:
        client.auth.kubernetes.login(role=role, jwt=token, mount_point=mount)


def _read_file(env: str, default: str) -> str:
    path = Path(os.environ.get(env, default))
    try:
        return path.read_text(encoding="utf-8").strip()
    except OSError as e:
        raise VaultDbError(f"не прочитать {path} ({env}): {e.strerror}") from None
