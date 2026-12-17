#!/bin/sh
# ТОЛЬКО ДЛЯ ПЕСОЧНИЦЫ: имитация Kubernetes, который выдаёт поду токен ServiceAccount.
#
#   issue_sa_token.sh <serviceaccount> [ttl_секунд]  → JWT в stdout
#
# В Kubernetes поду монтируется подписанный API-сервером JWT
# (/var/run/secrets/kubernetes.io/serviceaccount/token). Kubernetes в песочнице нет,
# поэтому токен такого же вида подписывает ключ RS256 в transit-движке k8s-issuer.
# Подписывать может только root (vault-init, scripts/check_sandbox.sh); воркеры —
# нет. В prod этого скрипта и движка k8s-issuer нет: Vault проверяет настоящие
# токены кластера (JWT auth с OIDC discovery кластера или Kubernetes auth).
#
# Нужны VAULT_ADDR, VAULT_TOKEN (root); необязательно SA_ISSUER, SA_NAMESPACE.
set -eu

sa=${1:?укажите имя ServiceAccount}
ttl=${2:-2592000}                       # 30 дней: в песочнице токен не обновляется
ns=${SA_NAMESPACE:-airflow}
iss=${SA_ISSUER:-https://kubernetes.sandbox.local}

b64url() { base64 -w0 | tr '+/' '-_' | tr -d '='; }

now=$(date +%s)
header='{"alg":"RS256","typ":"JWT"}'
# Те же поля, что в токене ServiceAccount Kubernetes.
payload=$(printf '{"iss":"%s","aud":["vault"],"sub":"system:serviceaccount:%s:%s","iat":%d,"nbf":%d,"exp":%d,"kubernetes.io":{"namespace":"%s","serviceaccount":{"name":"%s"}}}' \
  "$iss" "$ns" "$sa" "$now" "$now" "$((now + ttl))" "$ns" "$sa")

signing_input="$(printf '%s' "$header" | b64url).$(printf '%s' "$payload" | b64url)"
sig=$(vault write -field=signature k8s-issuer/sign/sa-signer \
        input="$(printf '%s' "$signing_input" | base64 -w0)" \
        hash_algorithm=sha2-256 signature_algorithm=pkcs1v15)
# transit отдаёт "vault:v<версия ключа>:<base64>", в JWT нужен base64url без "=".
printf '%s.%s\n' "$signing_input" "$(printf '%s' "${sig#vault:v*:}" | tr '+/' '-_' | tr -d '=')"
