#!/usr/bin/env python3
"""Перенос соединений из метабазы Airflow в Vault (KV v2) с удалением из метабазы.

Запуск (внутри контейнера Airflow, где есть доступ к метабазе и hvac):

    docker compose run --rm --no-deps -v "$PWD/scripts:/scripts:ro" \\
      -e VAULT_TOKEN=<токен админа команды> \\
      --entrypoint python airflow-scheduler /scripts/migrate_connections.py \\
      --team team_opera --conn-id my_pg --conn-id my_api [--dynamic-role my_pg=team_opera_pg] [--delete]

Без --delete соединения только копируются в Vault (удобно сначала проверить работу DAG-ов).
С --dynamic-role логин и пароль в Vault не переносятся: их будет выдавать Database Secrets Engine.
"""

from __future__ import annotations

import argparse
import json
import os
import sys

import hvac


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--team", required=True, help="команда: путь airflow/<team>/connections/")
    p.add_argument("--conn-id", action="append", required=True, help="conn_id (можно несколько раз)")
    p.add_argument("--dynamic-role", action="append", default=[], metavar="CONN_ID=ROLE",
                   help="выдавать учётку через database/creds/ROLE вместо хранения пароля")
    p.add_argument("--vault-addr", default=os.environ.get("VAULT_ADDR", "http://vault:8200"))
    p.add_argument("--mount-point", default="airflow")
    p.add_argument("--delete", action="store_true", help="удалить соединение из метабазы после переноса")
    p.add_argument("--dry-run", action="store_true", help="показать, что будет записано, без изменений")
    return p.parse_args()


def main() -> int:
    args = parse_args()
    token = os.environ.get("VAULT_TOKEN")
    if not token and not args.dry_run:
        print("Задайте VAULT_TOKEN (токен с политикой <team>-admin).", file=sys.stderr)
        return 2
    dynamic = dict(item.split("=", 1) for item in args.dynamic_role)

    from airflow.models import Connection
    from airflow.utils.session import create_session

    client = hvac.Client(url=args.vault_addr, token=token) if not args.dry_run else None

    with create_session() as session:
        for conn_id in args.conn_id:
            conn = session.query(Connection).filter(Connection.conn_id == conn_id).one_or_none()
            if conn is None:
                print(f"[skip] {conn_id}: нет в метабазе")
                continue

            secret = {
                "conn_type": conn.conn_type,
                "host": conn.host,
                "schema": conn.schema,
                "port": conn.port,
                "login": conn.login,
                "password": conn.password,
                "extra": conn.extra,
            }
            if conn_id in dynamic:
                secret.pop("login")
                secret.pop("password")
                secret["vault_dynamic_role"] = dynamic[conn_id]
            secret = {k: str(v) for k, v in secret.items() if v not in (None, "")}

            path = f"{args.team}/connections/{conn_id}"
            shown = {k: ("***" if k == "password" else v) for k, v in secret.items()}
            print(f"[{'dry-run' if args.dry_run else 'put'}] {args.mount_point}/{path}: {json.dumps(shown, ensure_ascii=False)}")
            if args.dry_run:
                continue

            client.secrets.kv.v2.create_or_update_secret(path=path, secret=secret, mount_point=args.mount_point)
            if args.delete:
                session.delete(conn)
                print(f"[delete] {conn_id}: удалено из метабазы Airflow")
    return 0


if __name__ == "__main__":
    sys.exit(main())
