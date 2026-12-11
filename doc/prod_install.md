# Подключение Vault к промышленному Airflow (Kubernetes, Helm)

Инструкция для платформенной команды: как перевести соединения и переменные
промышленного Airflow в HashiCorp Vault. Архитектура и мотивация: статья
«Airflow + Vault Архитектура» (https://kb.bi.group/c/K0I8sFxWUb, копия в
[airflow_vault_architecture.html](airflow_vault_architecture.html)).

## Исходные данные

- Airflow 2.10.3, CeleryExecutor, развёрнут в Kubernetes официальным Helm-чартом
  `apache-airflow/airflow`. Зависимости образа: [bi_prod_requirements.txt](../docker/airflow/bi_prod_requirements.txt).
- Vault уже установлен и тоже работает в Kubernetes. Его параметры нужно выяснить
  до начала работ, см. шаг 0.
- Пространство имён Airflow в примерах — `airflow`, релиз Helm — `airflow`,
  адрес Vault — `https://vault.vault.svc:8200` (сервис `vault` в пространстве имён
  `vault`). Замените на свои.

## Что будет сделано на этом этапе

Этап 1, один общий воркер:

- соединения и переменные хранятся в Vault (KV v2), в метабазе Airflow паролей нет;
- воркер входит в Vault через Kubernetes auth по своему ServiceAccount,
  без статических токенов в конфигурации;
- каждое обращение к секрету пишется в аудит-лог Vault;
- пароли маскируются в логах задач.

Чего этап 1 **не даёт**: разграничения между командами. Общий воркер читает
секреты всех команд, поэтому все секреты лежат в одной папке `airflow/shared/`.
Разделение по командам (`airflow/team_opera/`, `airflow/team_mdm/`, отдельные
воркеры и роли) и динамические учётки БД — этап 2, см. в конце документа.

## 0. Что выяснить про Vault

Ответы на эти вопросы определяют дальнейшие шаги. Команды выполняются с правами
на чтение в кластере (`kubectl`) и, где нужно, с токеном администратора Vault.

| Вопрос | Как узнать | На что влияет |
|---|---|---|
| В каком кластере и пространстве имён работает Vault | `kubectl get pods -A -l app.kubernetes.io/name=vault`, `helm list -A` (релиз с чартом vault) | Вариант настройки Kubernetes auth (шаг 1.3) |
| Адрес Vault для подов Airflow | `kubectl -n <ns-vault> get svc` — обычно `https://vault.<ns-vault>.svc:8200` | `url` в настройках воркера (шаг 3) |
| Включён ли TLS и кто выпустил сертификат | `kubectl -n <ns-vault> exec vault-0 -- vault status` (поле `Address`, схема `https`), `openssl s_client -connect <адрес>:8200` | Нужен ли CA-сертификат (`verify`, шаг 3) |
| Распечатан ли Vault, есть ли HA | `vault status`: `Sealed false`, `HA Enabled` | Готовность к работе; при `Sealed true` Vault не отвечает |
| Кто администратор Vault, как получить токен с правами на настройку | Владельцы Vault | Без этого шаг 1 не выполнить |
| Как люди входят в Vault (LDAP, OIDC, userpass) | `vault auth list` | Выдача политики `airflow-secrets-admin` (шаг 1.2) |
| Включён ли Kubernetes auth и для какого кластера | `vault auth list`, `vault read auth/kubernetes/config` | Можно ли переиспользовать или нужен новый путь, например `kubernetes-airflow` |
| Есть ли хранилище `airflow` и что в нём | `vault secrets list`, `vault kv list airflow/` | Не затереть чужие данные (шаг 1.1) |
| Включён ли аудит и куда он пишет | `vault audit list -detailed` | Шаг 1.1; лог должен лежать на постоянном томе (PVC) |
| Пропускают ли NetworkPolicy трафик от подов Airflow к Vault | `kubectl get networkpolicy -n <ns-vault>` и `-n airflow` | Без доступа воркер не войдёт в Vault |

Проверка сетевого доступа из пода воркера:

```bash
kubectl -n airflow exec -it <под-воркера> -- \
  python -c "import urllib.request; print(urllib.request.urlopen('https://vault.vault.svc:8200/v1/sys/health').status)"
```

Ответ `200` — Vault доступен и распечатан. Ошибка сертификата означает, что нужен
CA-сертификат (шаг 3).

## 1. Vault

Все команды выполняет администратор Vault (`VAULT_ADDR` и `VAULT_TOKEN`
администратора заданы в окружении). Airflow этот токен не получает.

### 1.1. Аудит и хранилище

```bash
# Аудит: если файлового аудита ещё нет
vault audit list
vault audit enable file file_path=/vault/logs/audit.log

# KV v2 с именем airflow: если ещё не включено
vault secrets list
vault secrets enable -path=airflow -version=2 kv
```

Путь `file_path` должен вести на постоянный том. Если аудит-лог нельзя записать,
Vault перестаёт отвечать на запросы: следите за местом на диске.

### 1.2. Политики

`airflow-worker.hcl` — воркер Airflow, только чтение:

```hcl
path "airflow/data/shared/connections/*" {
  capabilities = ["read"]
}
path "airflow/data/shared/variables/*" {
  capabilities = ["read"]
}
```

`airflow-secrets-admin.hcl` — люди, которые заводят и меняют секреты:

```hcl
path "airflow/data/shared/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/shared/*" {
  capabilities = ["list", "read", "delete"]
}
```

```bash
vault policy write airflow-worker airflow-worker.hcl
vault policy write airflow-secrets-admin airflow-secrets-admin.hcl
```

Сегмент `data/` в путях политик обязателен: так KV v2 устроен в API. В командах
`vault kv ...` его не пишут.

Политику `airflow-secrets-admin` выдайте администраторам секретов через ваш
способ входа людей в Vault (LDAP, OIDC). Пример для LDAP-группы:

```bash
vault write auth/ldap/groups/<группа-администраторов> policies=airflow-secrets-admin
```

### 1.3. Kubernetes auth

```bash
vault auth enable kubernetes
```

Если Kubernetes auth уже включён для другого кластера, включите отдельный путь:
`vault auth enable -path=kubernetes-airflow kubernetes`, и дальше везде пишите
`auth/kubernetes-airflow/...`, а в настройках воркера добавьте `"auth_mount_point": "kubernetes-airflow"`.

Настройка зависит от того, где работает Vault (шаг 0).

**Vault в том же кластере, что и Airflow.** Это ожидаемый вариант. Vault проверяет
токены подов через API кластера, используя собственный ServiceAccount; его Helm-чарт
по умолчанию выдаёт этому ServiceAccount нужную роль `system:auth-delegator`.
Достаточно адреса API:

```bash
vault write auth/kubernetes/config kubernetes_host=https://kubernetes.default.svc
```

**Vault в другом кластере.** Vault нужен ServiceAccount в кластере Airflow, через
который он проверяет токены подов (TokenReview):

```yaml
# vault-token-reviewer.yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: vault-token-reviewer
  namespace: airflow
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: vault-token-reviewer
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: system:auth-delegator
subjects:
  - kind: ServiceAccount
    name: vault-token-reviewer
    namespace: airflow
---
apiVersion: v1
kind: Secret
metadata:
  name: vault-token-reviewer
  namespace: airflow
  annotations:
    kubernetes.io/service-account.name: vault-token-reviewer
type: kubernetes.io/service-account-token
```

```bash
kubectl apply -f vault-token-reviewer.yaml

REVIEWER_JWT=$(kubectl -n airflow get secret vault-token-reviewer -o jsonpath='{.data.token}' | base64 -d)
K8S_CA=$(kubectl -n airflow get secret vault-token-reviewer -o jsonpath='{.data.ca\.crt}' | base64 -d)
K8S_HOST=$(kubectl config view --raw --minify -o jsonpath='{.clusters[0].cluster.server}')

vault write auth/kubernetes/config \
  kubernetes_host="$K8S_HOST" \
  kubernetes_ca_cert="$K8S_CA" \
  token_reviewer_jwt="$REVIEWER_JWT"
```

### 1.4. Роль воркера

Роль пускает в Vault только ServiceAccount воркеров Airflow. В Helm-чарте он
называется `<релиз>-worker`, то есть `airflow-worker`. Проверьте:

```bash
kubectl -n airflow get sa
```

```bash
vault write auth/kubernetes/role/airflow-worker \
  bound_service_account_names=airflow-worker \
  bound_service_account_namespaces=airflow \
  token_policies=airflow-worker \
  token_ttl=15m token_max_ttl=1h
```

У scheduler, webserver и triggerer свои ServiceAccount, в Vault они не входят.

## 2. Образ Airflow

В `bi_prod_requirements.txt` нет провайдера HashiCorp, добавьте строку:

```text
apache-airflow-providers-hashicorp
```

Версию провайдера и `hvac` возьмите из constraints-файла Airflow 2.10.3 для
вашей версии Python, чтобы не сломать остальные зависимости:

```bash
curl -s https://raw.githubusercontent.com/apache/airflow/constraints-2.10.3/constraints-3.11.txt \
  | grep -E '^(apache-airflow-providers-hashicorp|hvac)=='
```

и закрепите их в файле, например `apache-airflow-providers-hashicorp==<версия>`.

Пересоберите образ так же, как собираете его сейчас, и опубликуйте с новым тегом.
Проверка в собранном образе:

```bash
docker run --rm <registry>/airflow:<новый-тег> airflow providers list | grep hashicorp
```

## 3. Helm values

Secrets backend подключается **только у воркеров**. Тогда scheduler и webserver не
ходят в Vault, а `airflow connections get` в их подах не покажет секреты из Vault.

```yaml
images:
  airflow:
    repository: <registry>/airflow
    tag: <новый-тег>

workers:
  serviceAccount:
    create: true
    name: airflow-worker
  env:
    - name: AIRFLOW__SECRETS__BACKEND
      value: airflow.providers.hashicorp.secrets.vault.VaultBackend
    - name: AIRFLOW__SECRETS__BACKEND_KWARGS
      value: >-
        {"url": "https://vault.vault.svc:8200",
         "auth_type": "kubernetes", "kubernetes_role": "airflow-worker",
         "mount_point": "airflow", "kv_engine_version": 2,
         "connections_path": "shared/connections",
         "variables_path": "shared/variables",
         "config_path": null,
         "verify": "/etc/ssl/vault/ca.crt"}
  extraVolumes:
    - name: vault-ca
      secret:
        secretName: vault-ca
  extraVolumeMounts:
    - name: vault-ca
      mountPath: /etc/ssl/vault
      readOnly: true

config:
  core:
    hide_sensitive_var_conn_fields: "True"
    # Дополнительные слова: значения переменных с такими именами тоже маскируются.
    sensitive_var_conn_names: "token,secret,api_key,private_key"
```

Пояснения:

- `kubernetes_role` — роль из шага 1.4. Токен ServiceAccount backend читает сам из
  `/var/run/secrets/kubernetes.io/serviceaccount/token`.
- `verify` — CA-сертификат Vault, если сертификат выпущен внутренним УЦ. Секрет
  создаётся так: `kubectl -n airflow create secret generic vault-ca --from-file=ca.crt=<файл>`.
  Если сертификат Vault публично доверенный, уберите `verify`, `extraVolumes` и
  `extraVolumeMounts`.
- `config_path: null` — настройки Airflow из Vault не читаются.
- Имена ключей (`workers.env`, `workers.extraVolumes` и т. д.) сверьте с вашей
  версией чарта: `helm show values apache-airflow/airflow --version <версия-чарта>`.
  Если у вас в values уже есть `workers.env` или `config`, добавьте к ним, а не заменяйте.

Применение:

```bash
helm upgrade airflow apache-airflow/airflow -n airflow \
  --version <текущая-версия-чарта> -f values.yaml
```

Порядок поиска соединения у воркера: Vault → переменные окружения `AIRFLOW_CONN_*`
→ метабаза. Пока соединения не перенесены, DAG-и продолжают работать на метабазе,
поэтому шаг 3 можно выкатывать отдельно от переноса.

### Проверка входа в Vault

```bash
kubectl -n airflow exec -it <под-воркера> -- python -c "
from airflow.hooks.base import BaseHook
print(BaseHook.get_connection('<conn_id, уже лежащий в Vault>').host)"
```

В аудит-логе Vault должны появиться запросы `auth/kubernetes/login` и
`airflow/data/shared/connections/<conn_id>`.

## 4. Перенос соединений из метабазы в Vault

Секрет соединения в Vault — набор полей `conn_type`, `host`, `port`, `schema`,
`login`, `password`, `extra`. Путь: `airflow/shared/connections/<conn_id>`.

Перенос скриптом [scripts/migrate_connections.py](../scripts/migrate_connections.py):
ему нужен доступ к метабазе (под scheduler), библиотека `hvac` (есть в образе после
шага 2) и токен Vault с политикой `airflow-secrets-admin`.

```bash
kubectl -n airflow cp scripts/migrate_connections.py <под-scheduler>:/tmp/migrate_connections.py

kubectl -n airflow exec -it <под-scheduler> -- env \
  VAULT_ADDR=https://vault.vault.svc:8200 VAULT_TOKEN=<токен-администратора-секретов> \
  REQUESTS_CA_BUNDLE=<путь к CA Vault в поде, если нужен> \
  python /tmp/migrate_connections.py --team shared --conn-id pg_bi_mdm --conn-id ... --dry-run
```

Порядок:

1. `--dry-run`: посмотреть, что будет записано.
2. Без `--dry-run`: скопировать в Vault. Соединения остаются и в метабазе.
3. Проверить DAG-и, которые используют перенесённые соединения: воркер должен
   брать их из Vault (запросы видны в аудит-логе).
4. С `--delete`: скопировать ещё раз и удалить из метабазы.

Токен администратора не оставляйте в истории shell и в поде: используйте
короткоживущий токен (`vault token create -policy=airflow-secrets-admin -ttl=1h`).

Переменные Airflow переносятся вручную:

```bash
vault kv put airflow/shared/variables/<key> value=<значение>
airflow variables delete <key>   # в поде scheduler, после проверки
```

## 5. Убрать доступ к секретам в Airflow

1. **Метабаза.** Проверьте, что в ней не осталось паролей:

   ```sql
   SELECT conn_id FROM connection WHERE password IS NOT NULL AND password <> '';
   ```

   Соединения без пароля (например, `spark_default`) можно оставить.

2. **Переменные окружения.** Уберите `AIRFLOW_CONN_*` с паролями из values и
   Kubernetes Secrets: они имеют приоритет над метабазой, но видны всем, у кого
   есть `kubectl exec`.

3. **Airflow RBAC.** У ролей команд заберите права на Connections и Variables
   (Security → List Roles): `can_read`, `can_edit`, `can_create`, `can_delete` на
   `Connections` и `Variables`. Полный доступ — только у роли `Admin`
   платформенной команды.

4. **Kubernetes RBAC.** `kubectl exec` в поды воркеров даёт доступ к токену
   ServiceAccount и, значит, к секретам в Vault. Оставьте это право только
   платформенной команде.

## 6. Проверка

| Что проверяем | Как |
|---|---|
| В метабазе нет паролей | SQL-запрос из шага 5 возвращает пустой результат |
| Соединения берутся из Vault | В аудит-логе Vault есть `airflow/data/shared/connections/<conn_id>` от роли `airflow-worker` |
| Пароль маскируется | DAG с `print(BaseHook.get_connection("<conn_id>").password)` выводит `***` |
| Scheduler и webserver не читают Vault | `airflow connections get <conn_id>` в поде scheduler не находит соединение |
| Аудит пишется | `tail /vault/logs/audit.log` на сервере Vault |

## 7. Откат

1. Вернуть в values прежний тег образа и удалить `AIRFLOW__SECRETS__BACKEND*`
   из `workers.env`, выполнить `helm upgrade`.
2. Если соединения уже удалены из метабазы, восстановить их из Vault:

   ```bash
   vault kv get -format=json airflow/shared/connections/<conn_id>
   airflow connections add <conn_id> --conn-json '<JSON из data.data>'
   ```

Пока не выполнен шаг 4 с `--delete`, откат шага 3 ничего не ломает: соединения
остаются в метабазе.

## 8. Добавить новый секрет

Администратор секретов (политика `airflow-secrets-admin`):

```bash
vault kv put airflow/shared/connections/<conn_id> \
  conn_type=postgres host=<host> port=5432 schema=<database> \
  login=<login> password=<пароль>
```

В Airflow ничего менять не нужно: воркер читает секрет при каждом обращении к
соединению. В UI Airflow такое соединение не отображается.

## Этап 2: разделение по командам и динамические учётки

Следующие шаги, как в песочнице этого репозитория (см. [README.md](../README.md)):

1. **Отдельные воркеры команд.** В Helm-чарте один набор воркеров, поэтому
   воркеры команд разворачиваются отдельными Deployment-ами со своими
   ServiceAccount (`airflow-worker-team-opera`, `airflow-worker-team-mdm`),
   командой `airflow celery worker -q <team>` и своим `connections_path`
   (`team_opera/connections` и т. д.).
2. **Маршрутизация задач.** Cluster policy
   [config/airflow_local_settings.py](../config/airflow_local_settings.py)
   отправляет задачи DAG-ов из `dags/<team>/` в очередь `<team>`.
3. **Vault.** Политики `team_opera`, `team_mdm` (см. [vault/policies/](../vault/policies/)),
   по роли Kubernetes auth на каждую команду с привязкой к её ServiceAccount.
   Секреты переносятся из `airflow/shared/` в `airflow/<team>/`.
4. **Динамические учётки БД.** Database Secrets Engine и наш backend
   [lib/vault_team_backend](../lib/vault_team_backend/__init__.py) в образе
   (поле `vault_dynamic_role` в секрете соединения).
5. **Ротация** статических паролей в системах, где динамические учётки недоступны.
