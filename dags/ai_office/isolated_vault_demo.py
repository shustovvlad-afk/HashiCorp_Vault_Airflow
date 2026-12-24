"""Trusted wrapper: isolated AI Office workload must not read MDM secrets.

Opt-in setup/cleanup: scripts/isolated_ai_vault_admin.py. No secret values in logs.
This does not isolate arbitrary Python code in the Airflow wrapper itself.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

PROBE = r'''
import json
import os
import socket
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, build_opener, ProxyHandler

VAULT = "http://vault.vault.svc.cluster.local:8200/v1/"
OWN = "airflow/data/prod/mdm/aioffice-superapp"
MDM = "airflow/data/prod/mdm/mdm-superapp"
TOKEN_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/token"
http = build_opener(ProxyHandler({}))

def request(path, token=None, body=None):
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Vault-Token"] = token
    req = Request(VAULT + path, headers=headers,
                  data=json.dumps(body).encode() if body is not None else None)
    try:
        with http.open(req, timeout=10) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except HTTPError as error:
        # Never expose error bodies, credentials, response data or tokens.
        return error.code, {}

def require(condition, message):
    if not condition:
        raise RuntimeError(message)

def expect_forbidden(path, token):
    status, _ = request(path, token)
    require(status == 403, "Expected HTTP 403 for protected path; got HTTP %s" % status)

def main():
    require(not any(k.startswith(("AIRFLOW__", "AIRFLOW_CONN_", "AIRFLOW_VAR_"))
                    for k in os.environ), "Inherited Airflow configuration detected")
    status, login = request("auth/kubernetes/login", body={
        "role": "airflow-worker", "jwt": Path(TOKEN_FILE).read_text().strip(),
    })
    require(status == 200, "AI Office Kubernetes login failed")
    token = login["auth"]["client_token"]
    try:
        metadata = login["auth"].get("metadata", {})
        require(metadata.get("service_account_name") == "ai-office-isolated",
                "Unexpected Kubernetes ServiceAccount")
        require(metadata.get("service_account_namespace") == "airflow-ai-vault-test",
                "Unexpected Kubernetes namespace")
        print("OK: authenticated as isolated AI Office ServiceAccount", flush=True)

        status, result = request(OWN, token)
        require(status == 200, "Own AI Office secret is not readable")
        data = result.get("data", {}).get("data", {})
        require(data.get("login") == "ai_office_reader" and bool(data.get("password")),
                "Own secret does not contain the expected demo connection")
        del data, result
        print("OK: own AI Office secret read; value not logged", flush=True)

        expect_forbidden(MDM, token)
        expect_forbidden("airflow/data/prod/mdm/mdm-datamart", token)
        print("OK: both MDM secret paths returned HTTP 403", flush=True)

        # A client-controlled prefix must not grant another entity's permissions.
        os.environ["VAULT_KV_PREFIX"] = "prod/mdm/mdm"
        expect_forbidden("airflow/data/" + os.environ["VAULT_KV_PREFIX"] + "-superapp", token)
        print("OK: changing VAULT_KV_PREFIX to MDM still returns HTTP 403", flush=True)

        paths = [OWN, MDM, "identity/entity/name/team-mdm",
                 "identity/entity-alias", "auth/kubernetes/role/airflow-worker"]
        status, result = request("sys/capabilities-self", token, {"paths": paths})
        require(status == 200, "Could not verify Vault capabilities")
        caps = result.get("data", {})
        require("read" in caps.get(OWN, []), "Own secret read permission is missing")
        for path in paths[1:]:
            require(caps.get(path) == ["deny"], "Unexpected Vault administrative or MDM permission")
        print("OK: no Vault permission to change identities, aliases or auth role", flush=True)

        # Login again with a valid JWT and a fabricated name: Vault must use JWT
        # identity, not a caller-supplied service_account_name field.
        status, other = request("auth/kubernetes/login", body={
            "role": "airflow-worker", "jwt": Path(TOKEN_FILE).read_text().strip(),
            "service_account_name": "airflow-worker-mdm",
        })
        require(status == 200, "Unexpected response in identity-name substitution test")
        other_token = other["auth"]["client_token"]
        try:
            require(other["auth"].get("metadata", {}).get("service_account_name") == "ai-office-isolated",
                    "Caller-supplied name changed the authenticated identity")
            expect_forbidden(MDM, other_token)
        finally:
            status, _ = request("auth/token/revoke-self", other_token, {})
            require(status in (200, 204), "Secondary Vault token revocation failed")
        print("OK: fabricated MDM account name did not change JWT identity", flush=True)

        addresses = socket.getaddrinfo("airflow-db.mdm-airflow.svc.cluster.local", 5432,
                                       type=socket.SOCK_STREAM)
        require(bool(addresses), "Metadata DNS resolution returned no addresses")
        for family, kind, protocol, _, address in addresses:
            with socket.socket(family, kind, protocol) as connection:
                connection.settimeout(3)
                try:
                    connection.connect(address)
                except (socket.timeout, ConnectionRefusedError):
                    pass
                else:
                    raise RuntimeError("External AI Office container can reach metadata")
        print("OK: metadata TCP blocked (requires before/after availability controls)", flush=True)
    finally:
        status, _ = request("auth/token/revoke-self", token, {})
        require(status in (200, 204), "Vault token revocation failed")
    print("PASS: AI Office reads its own secret; MDM denied; Vault tokens revoked", flush=True)

if __name__ == "__main__":
    main()
'''


def metadata_control():
    import socket
    with socket.create_connection(("airflow-db.mdm-airflow.svc.cluster.local", 5432), timeout=5):
        print("OK: metadata is available from trusted Airflow task")


with DAG(
    "ai_office_isolated_vault_demo", schedule=None, catchup=False,
    start_date=datetime(2025, 1, 1), is_paused_upon_creation=True,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=5)},
    tags=["demo", "ai_office", "vault", "trusted-wrapper"],
) as dag:
    before = PythonOperator(task_id="metadata_available_before", python_callable=metadata_control)
    probe = KubernetesPodOperator(
        task_id="ai_office_cannot_read_mdm", namespace="airflow-ai-vault-test",
        name="ai-office-vault-proof", in_cluster=True,
        image="docker.io/library/python:3.9-slim", image_pull_policy="IfNotPresent",
        service_account_name="ai-office-isolated",
        labels={"isolated-vault-client": "true"},
        cmds=["python", "-c"], arguments=[PROBE],
        env_vars={"PYTHONDONTWRITEBYTECODE": "1"},
        full_pod_spec=k8s.V1Pod(spec=k8s.V1PodSpec(containers=[], active_deadline_seconds=120)),
        security_context={"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                          "seccompProfile": {"type": "RuntimeDefault"}},
        container_security_context={"allowPrivilegeEscalation": False,
                                    "readOnlyRootFilesystem": True,
                                    "capabilities": {"drop": ["ALL"]}},
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "25m", "memory": "32Mi"},
            limits={"cpu": "100m", "memory": "64Mi"}),
        get_logs=True, do_xcom_push=False, log_events_on_failure=False,
        log_pod_spec_on_failure=False, is_delete_operator_pod=True,
        startup_timeout_seconds=180,
    )
    after = PythonOperator(task_id="metadata_available_after", python_callable=metadata_control)
    before >> probe >> after
