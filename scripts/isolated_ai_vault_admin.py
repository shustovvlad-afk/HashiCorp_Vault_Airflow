"""Opt-in sandbox setup, RBAC verification and cleanup for the AI Office demo.

Run on Mac from the project root. Root auth is used only inside the dev-Vault pod.
State stores role configuration and entity IDs, never tokens or secret values.
"""
import argparse
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "infosec/isolated-ai-vault-state.json"
NS = "airflow-ai-vault-test"
ENTITY = "isolated-ai-office-demo"
ROLE_PATH = "auth/kubernetes/role/airflow-worker"
K = ["kubectl", "--context", "k3d-vault-airflow"]


def command(args, payload=None, accepted=(0,)):
    result = subprocess.run(args, input=payload, text=True, capture_output=True, timeout=60)
    if result.returncode not in accepted:
        # Do not dump potentially sensitive CLI output into logs.
        raise RuntimeError("Administrative command failed (exit %s); inspect cluster separately" % result.returncode)
    return result


def vault(args, payload=None):
    result = command(K + ["-n", "vault", "exec", "-i", "deploy/vault", "--", "sh", "-c",
                         'export VAULT_TOKEN="$VAULT_DEV_ROOT_TOKEN_ID"; exec vault "$@"',
                         "vault-admin"] + args,
                     json.dumps(payload) if payload is not None else None)
    output = result.stdout.strip()
    return json.loads(output) if output.startswith(("{", "[")) else {}


def read_role():
    return vault(["read", "-format=json", ROLE_PATH])["data"]


def save(state):
    STATE.parent.mkdir(exist_ok=True)
    STATE.write_text(json.dumps(state, indent=2), encoding="utf-8")


def verify_rbac():
    identity = "system:serviceaccount:%s:ai-office-isolated" % NS
    checks = [
        ["create", "pods", "-n", "mdm-airflow"],
        ["create", "pods", "-n", NS],
        ["get", "secrets", "-n", "mdm-airflow"],
        ["create", "serviceaccounts/airflow-worker-mdm", "--subresource=token", "-n", "mdm-airflow"],
        ["impersonate", "serviceaccounts/airflow-worker-mdm", "-n", "mdm-airflow"],
    ]
    for check in checks:
        result = command(K + ["auth", "can-i"] + check + ["--as=" + identity], accepted=(0, 1))
        if result.returncode != 1 or result.stdout.strip() != "no":
            raise RuntimeError("Unexpected external workload RBAC permission")
    print("OK: external AI Office SA cannot create pods, read MDM namespace Secrets, request MDM tokens or impersonate MDM")


def setup():
    if STATE.exists():
        raise RuntimeError("Demo state exists; verify/cleanup the earlier setup first")
    existing = command(K + ["get", "namespace", NS, "--ignore-not-found", "-o", "name"]).stdout
    ingress = command(K + ["-n", "vault", "get", "networkpolicy", "isolated-ai-vault-test",
                           "--ignore-not-found", "-o", "name"]).stdout
    if existing.strip() or ingress.strip():
        raise RuntimeError("Demo resources already exist; refusing to overwrite")
    names = vault(["list", "-format=json", "identity/entity/name"])
    if ENTITY in names:
        raise RuntimeError("Demo Vault entity already exists; refusing to overwrite")
    before = read_role()
    if before.get("alias_name_source") != "serviceaccount_name":
        raise RuntimeError("This demo requires the existing serviceaccount_name alias mode")
    if before.get("token_policies") != ["airflow-team"]:
        raise RuntimeError("Unexpected shared-role policies")
    if before.get("bound_service_account_namespaces") != ["mdm-airflow"]:
        raise RuntimeError("Unexpected role namespace binding; review before testing")
    # Confirm real current targets without reading their secret values.
    for suffix in ["aioffice-superapp", "mdm-superapp", "mdm-datamart"]:
        metadata = vault(["read", "-format=json", "airflow/metadata/prod/mdm/" + suffix])["data"]
        version = metadata["versions"][str(metadata["current_version"])]
        if version.get("destroyed") or version.get("deletion_time"):
            raise RuntimeError("Required demonstration secret has no readable current version")
    state = {"role_before": before, "role_expected": before, "entity_id": None}
    save(state)
    command(K + ["apply", "-f", str(ROOT / "k8s/isolated-ai-vault/base.yaml")])
    entity = vault(["write", "-format=json", "identity/entity", "-"], {
        "name": ENTITY, "metadata": {"team": "ai_office", "secret_prefix": "prod/mdm/aioffice"},
    })
    state["entity_id"] = entity["data"]["id"]
    save(state)
    accessor = vault(["read", "-format=json", "sys/auth/kubernetes"])["data"]["accessor"]
    vault(["write", "-format=json", "identity/entity-alias", "-"], {
        "name": NS + "/ai-office-isolated", "canonical_id": state["entity_id"],
        "mount_accessor": accessor,
    })
    extended = dict(before)
    extended["bound_service_account_namespaces"] = ["mdm-airflow", NS]
    state["role_expected"] = extended
    save(state)
    vault(["write", ROLE_PATH, "-"], extended)
    state["role_expected"] = read_role()
    save(state)
    verify_rbac()
    print("Setup complete; shared role/policy reused; no existing team aliases or secret values changed")


def cleanup():
    state = json.loads(STATE.read_text(encoding="utf-8"))
    # Remove runtime access first; no whole-cluster or main deployment changes.
    command(K + ["-n", "vault", "delete", "networkpolicy", "isolated-ai-vault-test", "--ignore-not-found"])
    command(K + ["delete", "namespace", NS, "--ignore-not-found", "--wait=false"])
    current = read_role()
    if current not in (state["role_before"], state["role_expected"]):
        raise RuntimeError("Shared role changed independently; state retained, manual restore review required")
    vault(["write", ROLE_PATH, "-"], state["role_before"])
    if state.get("entity_id"):
        vault(["delete", "identity/entity/id/" + state["entity_id"]])
    if read_role() != state["role_before"]:
        raise RuntimeError("Role restoration mismatch; state retained")
    STATE.unlink()
    print("Cleanup complete: role restored; demo entity, ingress and namespace removed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["setup", "verify", "cleanup"])
    action = parser.parse_args().action
    {"setup": setup, "verify": verify_rbac, "cleanup": cleanup}[action]()
