"""Offline checks for the external probe; no Airflow/Kubernetes installation needed."""
import ast
import contextlib
import io
import os
from pathlib import Path
import socket
import unittest
from unittest.mock import MagicMock, patch


DAG_FILE = Path(__file__).resolve().parents[1] / "dags/mdm/isolated_container_demo.py"
tree = ast.parse(DAG_FILE.read_text(encoding="utf-8"))
probe = next(
    ast.literal_eval(node.value)
    for node in tree.body
    if isinstance(node, ast.Assign)
    and any(isinstance(target, ast.Name) and target.id == "PROBE" for target in node.targets)
)
scope = {"__name__": "probe_under_test"}
exec(compile(probe, "external_probe", "exec"), scope)
control_node = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                    and node.name == "metadata_control")
exec(compile(ast.Module(body=[control_node], type_ignores=[]), "trusted_control", "exec"), scope)
scope.update(META_HOST="metadata.invalid", META_PORT=5432)


class ProbeTests(unittest.TestCase):
    def run_probe(self, connection_error=None, dns_error=None, extra_env=None,
                  token_exists=False, airflow_present=False):
        env = {"META_HOST": "metadata.invalid", "META_PORT": "5432", "DEMO_PARAMETER": "test"}
        env.update(extra_env or {})
        connection = MagicMock()
        connection.connect.side_effect = connection_error
        manager = MagicMock()
        manager.__enter__.return_value = connection
        with contextlib.ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, env, clear=True))
            stack.enter_context(patch("pathlib.Path.exists", return_value=token_exists))
            stack.enter_context(patch("importlib.util.find_spec", return_value=object() if airflow_present else None))
            stack.enter_context(patch("socket.getaddrinfo", side_effect=dns_error, return_value=[
                (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 5432))
            ]))
            stack.enter_context(patch("socket.socket", return_value=manager))
            output = stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            scope["main"]()
            return output.getvalue()

    def test_timeout_with_successful_dns_is_expected(self):
        self.assertIn("PASS:", self.run_probe(connection_error=socket.timeout()))

    def test_reachable_metadata_fails(self):
        with self.assertRaisesRegex(RuntimeError, "can reach metadata"):
            self.run_probe()

    def test_dns_failure_is_not_a_pass(self):
        with self.assertRaises(socket.gaierror):
            self.run_probe(dns_error=socket.gaierror("DNS failure"))

    def test_k3d_rejection_requires_positive_controls(self):
        self.assertIn("positive controls required", self.run_probe(connection_error=ConnectionRefusedError()))

    def test_stopped_database_fails_trusted_control(self):
        with patch("socket.create_connection", side_effect=ConnectionRefusedError()):
            with self.assertRaises(ConnectionRefusedError):
                scope["metadata_control"]()

    def test_unreachable_network_is_not_a_pass(self):
        with self.assertRaises(OSError):
            self.run_probe(connection_error=OSError("Network unreachable"))

    def test_inherited_airflow_settings_fail(self):
        with self.assertRaisesRegex(RuntimeError, "Unexpected Airflow"):
            self.run_probe(extra_env={"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "dummy"})

    def test_mounted_kubernetes_token_fails(self):
        with self.assertRaisesRegex(RuntimeError, "Kubernetes token"):
            self.run_probe(token_exists=True)

    def test_airflow_in_external_image_fails(self):
        with self.assertRaisesRegex(RuntimeError, "contains Airflow"):
            self.run_probe(airflow_present=True)

    def test_missing_forwarded_parameter_fails(self):
        with self.assertRaisesRegex(RuntimeError, "parameter is missing"):
            self.run_probe(extra_env={"DEMO_PARAMETER": ""})


if __name__ == "__main__":
    unittest.main()
