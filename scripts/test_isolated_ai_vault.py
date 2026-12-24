"""Offline failure-path tests; no live credentials, Airflow or Vault required."""
import ast
import contextlib
import io
import os
from pathlib import Path
import socket
import unittest
from unittest.mock import MagicMock, patch

tree = ast.parse((Path(__file__).resolve().parents[1] /
                  "dags/ai_office/isolated_vault_demo.py").read_text(encoding="utf-8"))
source = next(ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign)
              and any(isinstance(t, ast.Name) and t.id == "PROBE" for t in n.targets))


class IsolationTests(unittest.TestCase):
    def simulate(self, mdm_status=403, own_status=200, forged_identity=False,
                 admin_allowed=False, connect_error=None, dns_error=None, revoke_status=204):
        scope = {"__name__": "test_probe"}
        exec(compile(source, "vault_probe", "exec"), scope)
        revoked = []
        secret = "DO_NOT_LOG_TEST_SECRET"

        def request(path, token=None, body=None):
            if path == "auth/kubernetes/login":
                is_forged = "service_account_name" in body
                return 200, {"auth": {"client_token": "TEST_TOKEN_2" if is_forged else "TEST_TOKEN_1",
                    "metadata": {"service_account_name": "airflow-worker-mdm" if is_forged and forged_identity else "ai-office-isolated",
                                 "service_account_namespace": "airflow-ai-vault-test"}}}
            if path == scope["OWN"]:
                return own_status, {"data": {"data": {"login": "ai_office_reader", "password": secret}}}
            if path.startswith("airflow/data/"):
                return mdm_status, {"data": {"data": {"password": secret}}}
            if path == "sys/capabilities-self":
                caps = {p: ["read"] if p == scope["OWN"] else ["deny"] for p in body["paths"]}
                if admin_allowed:
                    caps["identity/entity-alias"] = ["update"]
                return 200, {"data": caps}
            if path == "auth/token/revoke-self":
                revoked.append(token)
                return revoke_status, {}
            raise AssertionError("Unexpected test request")

        connection = MagicMock()
        connection.connect.side_effect = connect_error
        manager = MagicMock()
        manager.__enter__.return_value = connection
        output = io.StringIO()
        scope["request"] = request
        with patch.dict(os.environ, {}, clear=True), patch("pathlib.Path.read_text", return_value="TEST_JWT"), \
                patch("socket.getaddrinfo", side_effect=dns_error, return_value=[
                    (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 5432))]), \
                patch("socket.socket", return_value=manager), contextlib.redirect_stdout(output):
            try:
                scope["main"]()
            finally:
                self.assertNotIn(secret, output.getvalue())
                self.assertNotIn("TEST_TOKEN", output.getvalue())
                self.assertIn("TEST_TOKEN_1", revoked)
        self.assertIn("TEST_TOKEN_2", revoked)
        return output.getvalue()

    def test_expected_isolation_and_token_revocation(self):
        self.assertIn("PASS:", self.simulate(connect_error=ConnectionRefusedError()))

    def test_timeout_also_supported(self):
        self.assertIn("PASS:", self.simulate(connect_error=socket.timeout()))

    def test_mdm_readable_is_failure(self):
        with self.assertRaisesRegex(RuntimeError, "Expected HTTP 403"):
            self.simulate(mdm_status=200)

    def test_missing_mdm_secret_is_not_isolation_proof(self):
        with self.assertRaisesRegex(RuntimeError, "Expected HTTP 403"):
            self.simulate(mdm_status=404)

    def test_own_secret_must_be_readable(self):
        with self.assertRaisesRegex(RuntimeError, "Own AI Office"):
            self.simulate(own_status=403)

    def test_forged_identity_must_fail(self):
        with self.assertRaisesRegex(RuntimeError, "changed the authenticated identity"):
            self.simulate(forged_identity=True)

    def test_vault_admin_access_must_fail(self):
        with self.assertRaisesRegex(RuntimeError, "administrative"):
            self.simulate(admin_allowed=True)

    def test_metadata_reachable_must_fail(self):
        with self.assertRaisesRegex(RuntimeError, "can reach metadata"):
            self.simulate()

    def test_dns_failure_must_fail(self):
        with self.assertRaises(socket.gaierror):
            self.simulate(dns_error=socket.gaierror())

    def test_revocation_failure_must_fail(self):
        with self.assertRaisesRegex(RuntimeError, "revocation failed"):
            self.simulate(revoke_status=503)


if __name__ == "__main__":
    unittest.main()
