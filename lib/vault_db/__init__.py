"""Подключение DAG-ов к базам данных через Vault.

DAG знает только сервер, базу и учётку. Пароль модуль берёт из Vault в момент
вызова и отдаёт готовый hook; в метабазу, конфиг и UI Airflow пароль не попадает::

    from vault_db import postgres_hook

    hook = postgres_hook(server="pg-prod-01", database="vault_test", login="mdm_reader")
    hook.get_first("SELECT 1")

Где лежит секрет (KV v2, mount ``airflow``)::

    airflow/<команда>/<сервер>/<база>/<учётка>
        password   обязательно
        port       необязательно (по умолчанию 5432)
        conn_type  необязательно (по умолчанию postgres)

Задача выполняется в своём поде (KubernetesExecutor). Команду (``mdm``) задаёт не DAG,
а политика кластера Airflow: ServiceAccount пода и переменная ``VAULT_KV_PREFIX``.
В Vault под входит по токену своего ServiceAccount (Kubernetes auth). Роль Vault и
политика одни на все команды; команду Vault определяет по ServiceAccount (сущность
команды, ``metadata.team``) и пускает только в ``airflow/<команда>/*``. Если указать
чужой ``VAULT_KV_PREFIX``, Vault ответит 403. Каждое чтение пишется в аудит Vault.

Пароль регистрируется в маскировщике логов Airflow: ``print(password)`` даст ``***``.
Код задачи выполняется в том же процессе, поэтому полностью спрятать пароль от
автора DAG-а нельзя. Защита: доступ только к секретам своей команды, аудит чтений
и регулярная смена паролей (следующий шаг — динамические учётки Vault).

Настройки (переменные окружения пода задачи):

* ``VAULT_ADDR`` — адрес Vault (по умолчанию ``http://vault.vault.svc:8200``);
* ``VAULT_CACERT`` — CA-сертификат Vault, если сертификат выпущен внутренним УЦ
  (по умолчанию — системные корневые сертификаты);
* ``VAULT_KV_MOUNT`` — mount KV v2 (по умолчанию ``airflow``);
* ``VAULT_KV_PREFIX`` — папка команды в KV (обязательно, например ``mdm``);
* ``VAULT_AUTH_METHOD`` — ``kubernetes`` (по умолчанию) или ``jwt``;
* ``VAULT_AUTH_ROLE`` — роль в Vault (по умолчанию ``airflow-worker``);
* ``VAULT_AUTH_MOUNT`` — путь метода входа (по умолчанию ``jwt`` / ``kubernetes``);
* ``VAULT_SA_TOKEN_FILE`` — токен ServiceAccount
  (по умолчанию ``/var/run/secrets/kubernetes.io/serviceaccount/token``).

``kubernetes`` — Vault спрашивает API Kubernetes (TokenReview), поэтому токен удалённого
пода сразу перестаёт работать. ``jwt`` — Vault сам проверяет подпись токена по ключам
кластера (``oidc_discovery_url``), если до API кластера Vault не достаёт.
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
        raise VaultDbError("не задан VAULT_KV_PREFIX (папка команды в Vault; ставит политика кластера)")
    return prefix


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
