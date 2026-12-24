"""Проверки нового формата пути и привязки пароля к серверу/базе/учётке, без Vault."""
import os
import sys
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import vault_db


class VaultDbTests(unittest.TestCase):
    def test_team_paths(self):
        for prefix in ("mdm", "aioffice"):
            with patch.dict(os.environ, {"VAULT_KV_PREFIX": f"prod/mdm/{prefix}"}):
                self.assertEqual(vault_db.secret_path(), f"prod/mdm/{prefix}-superapp")
                self.assertEqual(vault_db.secret_path("datamart"), f"prod/mdm/{prefix}-datamart")

    def test_reject_path_injection(self):
        with patch.dict(os.environ, {"VAULT_KV_PREFIX": "prod/mdm/mdm"}):
            for name in ("../aioffice-superapp", "x/y", "*", "", "..", "superapp\n"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    vault_db.secret_path(name)
        for prefix in ("mdm", "prod/../mdm", "prod/mdm/*", "prod/mdm/mdm/extra"):
            with patch.dict(os.environ, {"VAULT_KV_PREFIX": prefix}), self.assertRaises(vault_db.VaultDbError):
                vault_db.secret_path()

    def test_connection_binding(self):
        module = ModuleType("airflow.models.connection")
        module.Connection = lambda **kwargs: SimpleNamespace(**kwargs)
        data = dict(host="db", database="vault_test", login="mdm_reader",
                    password="synthetic-test-value", port=5432, conn_type="postgres")
        with patch.dict(sys.modules, {"airflow.models.connection": module}), \
             patch.dict(os.environ, {"VAULT_KV_PREFIX": "prod/mdm/mdm"}), \
             patch.object(vault_db, "_read_secret", return_value=data) as read:
            conn = vault_db._connection("db", "vault_test", "mdm_reader", "postgres")
            self.assertEqual(conn.host, "db")
            read.assert_called_with("prod/mdm/mdm-superapp")
            for args in (("other", "vault_test", "mdm_reader"),
                         ("db", "other", "mdm_reader"), ("db", "vault_test", "postgres")):
                with self.subTest(args=args), self.assertRaises(vault_db.SecretNotFound):
                    vault_db._connection(*args, "postgres")
            del data["host"]
            with self.assertRaises(vault_db.SecretNotFound):
                vault_db._connection("db", "vault_test", "mdm_reader", "postgres")


if __name__ == "__main__":
    unittest.main()
