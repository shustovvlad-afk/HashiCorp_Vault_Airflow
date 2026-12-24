#!/usr/bin/env python3
"""Перенос соединений из метабазы Airflow в Vault с удалением из метабазы.

Соединение копируется в airflow/prod/mdm/<префикс команды>-<conn_id>.
--secret-name задаёт другой суффикс для одного conn_id. Поля: host, database, login, password, port, conn_type.
Существующий секрет не перезаписывается (CAS=0).
После переноса DAG вызывает vault_db.postgres_hook(server, database, login) вместо conn_id.

Запуск в разовом поде scripts/airflow_cli.sh (есть доступ и к метабазе, и к Vault):

    ./scripts/airflow_cli.sh VAULT_TOKEN=<токен админа команды> -- \\
      python - --team mdm --conn-id my_pg [--conn-id ...] [--delete] \\
      < scripts/migrate_connections.py

Без --delete соединения только копируются в Vault (удобно сначала перевести DAG-и).
"""

from __future__ import annotations

import argparse
import os
import sys

import hvac


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--team", required=True, choices=("mdm", "ai_office"))
    p.add_argument("--secret-name", help="суффикс секрета (например superapp); только с одним --conn-id")
    p.add_argument("--conn-id", action="append", required=True, help="conn_id (можно несколько раз)")
    p.add_argument("--vault-addr", default=os.environ.get("VAULT_ADDR", "http://vault.vault.svc:8200"))
    p.add_argument("--mount-point", default="airflow")
    p.add_argument("--delete", action="store_true", help="удалить соединение из метабазы после переноса")
    p.add_argument("--dry-run", action="store_true", help="показать, что будет записано, без изменений")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    import re
    if args.secret_name and len(args.conn_id) != 1:
        raise ValueError("--secret-name требует ровно один --conn-id")
    token = os.environ.get("VAULT_TOKEN")
    if not token and not args.dry_run:
        print("Задайте VAULT_TOKEN (токен администратора секретов команды, политика airflow-team-admin).", file=sys.stderr)
        return 2

    from airflow.models import Connection
    from airflow.utils.session import create_session

    client = hvac.Client(url=args.vault_addr, token=token) if not args.dry_run else None
    failed = 0

    with create_session() as session:
        for conn_id in args.conn_id:
            conn = session.query(Connection).filter(Connection.conn_id == conn_id).one_or_none()
            if conn is None:
                print(f"[skip] {conn_id}: нет в метабазе")
                continue
            missing = [f for f in ("host", "schema", "login", "password") if not getattr(conn, f)]
            if missing:
                print(f"[skip] {conn_id}: не заполнено {', '.join(missing)}")
                failed += 1
                continue

            name = args.secret_name or conn_id
            if not re.fullmatch(r"[A-Za-z0-9_.:@-]+", name) or name in (".", ".."):
                raise ValueError("недопустимое имя секрета")
            prefix = "mdm" if args.team == "mdm" else "aioffice"
            path = f"prod/mdm/{prefix}-{name}"
            secret = {"password": conn.password, "conn_type": conn.conn_type,
                      "host": conn.host, "database": conn.schema, "login": conn.login}
            if conn.port:
                secret["port"] = str(conn.port)
            shown = ", ".join(f"{k}={'***' if k == 'password' else v}" for k, v in secret.items())
            print(f"[{'dry-run' if args.dry_run else 'put'}] {conn_id} -> {args.mount_point}/{path}: {shown}")
            print(f"        в DAG: postgres_hook(server={conn.host!r}, database={conn.schema!r}, login={conn.login!r}, secret_name={name!r})")
            if args.dry_run:
                continue

            # Не перезаписывать уже существующий секрет при переносе.
            client.secrets.kv.v2.create_or_update_secret(path=path, secret=secret, mount_point=args.mount_point, cas=0)
            if args.delete:
                session.delete(conn)
                print(f"[delete] {conn_id}: удалено из метабазы Airflow")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
