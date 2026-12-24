"""Opt-in demo: trusted Airflow wrapper -> Python pod without metadata access.

Apply k8s/isolated-demo/base.yaml first. This does not make arbitrary DAG
authors trusted; see doc/isolated_container_demo.md before enabling RBAC.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

META_HOST = "airflow-db.mdm-airflow.svc.cluster.local"
META_PORT = 5432

# No Airflow imports, metadata credentials, kube token or mounted project files.
PROBE = r'''
import importlib.util
import os
import socket
from pathlib import Path

def main():
    forbidden = [key for key in os.environ if key.startswith(("AIRFLOW__", "AIRFLOW_CONN_", "AIRFLOW_VAR_"))]
    if forbidden or Path("/var/run/secrets/kubernetes.io/serviceaccount/token").exists():
        raise RuntimeError("Unexpected Airflow configuration or Kubernetes token")
    if importlib.util.find_spec("airflow") is not None:
        raise RuntimeError("External image unexpectedly contains Airflow")
    if not os.environ.get("DEMO_PARAMETER"):
        raise RuntimeError("Explicitly forwarded non-secret parameter is missing")
    print("OK: selected parameter received; Airflow Variables API is not installed", flush=True)
    host = os.environ["META_HOST"]
    # DNS errors are failures, never evidence of isolation.
    addresses = socket.getaddrinfo(host, int(os.environ["META_PORT"]), type=socket.SOCK_STREAM)
    if not addresses:
        raise RuntimeError("No metadata addresses resolved")
    for family, socktype, protocol, _, address in addresses:
        with socket.socket(family, socktype, protocol) as connection:
            connection.settimeout(3)
            try:
                connection.connect(address)
            except socket.timeout:
                print("BLOCKED: metadata TCP connection timed out", flush=True)
            except ConnectionRefusedError:
                # k3d/kube-router rejects denied traffic with ECONNREFUSED.
                # This is meaningful only together with the before/after positive
                # controls and the documented same-pod policy toggle validation.
                print("BLOCKED: metadata TCP connection refused (positive controls required)", flush=True)
            else:
                raise RuntimeError("FAIL: external container can reach metadata database")
            # DNS/unreachable/other errors propagate. A stopped database must fail
            # the trusted before/after controls; this probe alone is not proof.
    print("PASS: external probe blocked; no inherited Airflow settings or SA token; verify controls", flush=True)

if __name__ == "__main__":
    main()
'''


def metadata_control():
    """Positive control on each side of the external probe; no DB login."""
    import socket

    with socket.create_connection((META_HOST, META_PORT), timeout=5):
        print("OK: metadata TCP endpoint is reachable from trusted Airflow task")


def selected_parameter():
    # This single key MUST contain non-secret demo configuration only.
    # The value is visible in Airflow XCom/rendered fields and the pod spec.
    value = Variable.get("isolated_demo_parameter", default_var="demo-value")
    if not isinstance(value, str) or not value or len(value) > 64:
        raise ValueError("isolated_demo_parameter must be 1..64 characters")
    return value


with DAG(
    "mdm_isolated_container_demo",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=5)},
    tags=["demo", "mdm", "isolated-container", "trusted-wrapper"],
) as dag:
    before = PythonOperator(task_id="metadata_available_before", python_callable=metadata_control)
    parameter = PythonOperator(
        task_id="selected_parameter", python_callable=selected_parameter,
        show_return_value_in_logs=False,
    )
    isolated = KubernetesPodOperator(
        task_id="isolated_probe",
        namespace="airflow-isolated-demo",
        name="metadata-denied",
        image="docker.io/library/python:3.9-slim",
        image_pull_policy="IfNotPresent",
        in_cluster=True,
        service_account_name="isolated-demo",
        cmds=["python", "-c"],
        arguments=[PROBE],
        env_vars={
            "META_HOST": META_HOST,
            "META_PORT": str(META_PORT),
            "DEMO_PARAMETER": "{{ ti.xcom_pull(task_ids='selected_parameter') }}",
            "PYTHONDONTWRITEBYTECODE": "1",
        },
        full_pod_spec=k8s.V1Pod(spec=k8s.V1PodSpec(
            containers=[], automount_service_account_token=False,
            active_deadline_seconds=120,
        )),
        security_context={
            "runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        container_security_context={
            "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"]},
        },
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "25m", "memory": "32Mi"},
            limits={"cpu": "100m", "memory": "64Mi"},
        ),
        do_xcom_push=False,
        get_logs=True,
        log_events_on_failure=False,
        is_delete_operator_pod=True,
        startup_timeout_seconds=180,
    )
    after = PythonOperator(task_id="metadata_available_after", python_callable=metadata_control)
    before >> parameter >> isolated >> after
