> Обновление 24.12.2026: актуальный формат именованных секретов — в разделе
> «Формат Secret Engine» корневого README.md. Старые пути ниже относятся к предыдущей версии.

# Подключение Vault к промышленному Airflow (Kubernetes, Helm)

Инструкция для платформенной команды: как перевести пароли к базам данных
промышленного Airflow в HashiCorp Vault. Архитектура и мотивация: статья
«Airflow + Vault Архитектура» (https://kb.bi.group/c/K0I8sFxWUb, копия в
[airflow_vault_architecture.html](airflow_vault_architecture.html)).

## Исходные данные

- Airflow 2.10.3, **KubernetesExecutor** (каждая задача — отдельный под, его создаёт
  scheduler), развёрнут в Kubernetes официальным Helm-чартом
  `apache-airflow/airflow`. Зависимости образа: [bi_prod_requirements.txt](../docker/airflow/bi_prod_requirements.txt).
- Vault уже установлен и тоже работает в Kubernetes. Его параметры нужно выяснить
  до начала работ, см. шаг 0.
- Пространство имён Airflow в примерах — `airflow`, релиз Helm — `airflow`,
  адрес Vault — `https://vault.vault.svc:8200` (сервис `vault` в пространстве имён
  `vault`). Замените на свои.

## Как устроено

Airflow о Vault не знает: secrets backend не настраивается, соединений с паролями в
Airflow нет. DAG указывает сервер, базу и учётку, а пароль в момент выполнения задачи
берёт из Vault Python-модуль [vault_db](../lib/vault_db/__init__.py):

```python
from vault_db import postgres_hook

hook = postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")
rows = hook.get_records("SELECT ...")
```

Секреты лежат в хранилище KV v2 `airflow`, путь задаёт команда, сервер, база и учётка:

```text
airflow/<команда>/<сервер>/<база>/<учётка>
    password    обязательно
    port        необязательно, по умолчанию 5432
    conn_type   необязательно, по умолчанию postgres
```

Пример: `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`.

Задача выполняется в своём поде. Папку команды задаёт не DAG, а окружение пода
(`VAULT_KV_PREFIX`; на этапе 2 его ставит политика кластера). Под входит в Vault через
Kubernetes auth по токену своего ServiceAccount, токен Vault нужен только на время чтения
секрета и сразу отзывается.

`vault_db` пока умеет только PostgreSQL (`postgres_hook`). Соединения с MS SQL, Oracle,
ClickHouse и другими системами остаются в Airflow, пока для них не добавлены свои функции.

## Что будет сделано на этом этапе

Этап 1, все поды задач с ServiceAccount `airflow-worker` из Helm-чарта, одна папка команды `mdm`:

- пароли к PostgreSQL хранятся в Vault (KV v2), в метабазе Airflow их нет;
- под задачи входит в Vault через Kubernetes auth по своему ServiceAccount,
  без статических токенов в конфигурации;
- каждое обращение к секрету пишется в аудит-лог Vault;
- пароли маскируются в логах задач.

Чего этап 1 **не даёт**: разграничения между командами. Поды задач всех команд получают
один ServiceAccount, поэтому любой DAG может прочитать секреты `airflow/mdm/`.
ServiceAccount на команду, политика кластера и отдельный DAG processor — этап 2, см. в
конце документа.

## 0. Что выяснить про Vault

Ответы на эти вопросы определяют дальнейшие шаги. Команды выполняются с правами
на чтение в кластере (`kubectl`) и, где нужно, с токеном администратора Vault.

| Вопрос | Как узнать | На что влияет |
|---|---|---|
| В каком кластере и пространстве имён работает Vault | `kubectl get pods -A -l app.kubernetes.io/name=vault`, `helm list -A` (релиз с чартом vault) | Вариант настройки Kubernetes auth (шаг 1.3) |
| Адрес Vault для подов Airflow | `kubectl -n <ns-vault> get svc` — обычно `https://vault.<ns-vault>.svc:8200` | `VAULT_ADDR` подов задач (шаг 3) |
| Включён ли TLS и кто выпустил сертификат | `kubectl -n <ns-vault> exec vault-0 -- vault status` (поле `Address`, схема `https`), `openssl s_client -connect <адрес>:8200` | Нужен ли CA-сертификат (`VAULT_CACERT`, шаг 3) |
| Распечатан ли Vault, есть ли HA | `vault status`: `Sealed false`, `HA Enabled` | Готовность к работе; при `Sealed true` Vault не отвечает |
| Кто администратор Vault, как получить токен с правами на настройку | Владельцы Vault | Без этого шаг 1 не выполнить |
| Как люди входят в Vault (LDAP, OIDC, userpass) | `vault auth list` | Выдача политики `airflow-team-admin` и привязка к команде (шаги 1.2, 1.5) |
| Включён ли Kubernetes auth и для какого кластера | `vault auth list`, `vault read auth/kubernetes/config` | Можно ли переиспользовать или нужен новый путь, например `kubernetes-airflow` |
| Есть ли хранилище `airflow` и что в нём | `vault secrets list`, `vault kv list airflow/` | Не затереть чужие данные (шаг 1.1) |
| Включён ли аудит и куда он пишет | `vault audit list -detailed` | Шаг 1.1; лог должен лежать на постоянном томе (PVC) |
| Пропускают ли NetworkPolicy трафик от подов Airflow к Vault | `kubectl get networkpolicy -n <ns-vault>` и `-n airflow` | Без доступа под задачи не войдёт в Vault |

Проверка сетевого доступа из пода задачи (или временного пода с ServiceAccount `airflow-worker`):

```bash
kubectl -n airflow exec -it <под-задачи> -- \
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

Файлы политик — в [vault/policies/](../vault/policies/). Политик две, и они **общие для
всех команд**: команду Vault подставляет сам из метаданных сущности (identity entity),
к которой привязан ServiceAccount пода задачи или учётка человека (шаг 1.5).

`airflow-team.hcl` — поды задач Airflow, только чтение секретов своей команды:

```hcl
path "airflow/data/{{identity.entity.metadata.team}}/*" {
  capabilities = ["read"]
}
```

`airflow-team-admin.hcl` — люди, которые заводят и меняют секреты своей команды:

```hcl
path "airflow/data/{{identity.entity.metadata.team}}/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/{{identity.entity.metadata.team}}/*" {
  capabilities = ["list", "read", "delete"]
}
# Чтобы в UI можно было дойти до своей папки.
path "airflow/metadata/" {
  capabilities = ["list"]
}
```

```bash
vault policy write airflow-team vault/policies/airflow-team.hcl
vault policy write airflow-team-admin vault/policies/airflow-team-admin.hcl
```

Сегменты `data/` и `metadata/` в путях политик обязательны: так KV v2 устроен в API.
В командах `vault kv ...` их не пишут. Если у сущности нет `metadata.team`, шаблон не
раскрывается и путь в политику не попадает: такой токен не читает ничего.

Политику `airflow-team-admin` выдайте администраторам секретов команды через ваш способ
входа людей в Vault (LDAP, OIDC), а команду задайте сущностью (шаг 1.5). Пример для
LDAP-группы:

```bash
vault write auth/ldap/groups/<группа-администраторов-mdm> policies=airflow-team-admin
```

### 1.3. Kubernetes auth

```bash
vault auth enable kubernetes
```

Если Kubernetes auth уже включён для другого кластера, включите отдельный путь:
`vault auth enable -path=kubernetes-airflow kubernetes`, и дальше везде пишите
`auth/kubernetes-airflow/...`, а подам задач задайте `VAULT_AUTH_MOUNT=kubernetes-airflow` (`workers.env`).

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

### 1.4. Роль подов задач

Роль одна на все команды. Она пускает в Vault ServiceAccount-ы из пространства имён
Airflow, а права определяет сущность команды (шаг 1.5). В Helm-чарте ServiceAccount
подов задач (KubernetesExecutor берёт его из шаблона пода) называется `<релиз>-worker`,
то есть `airflow-worker`. Проверьте:

```bash
kubectl -n airflow get sa
```

```bash
vault write auth/kubernetes/role/airflow-worker \
  bound_service_account_names='*' \
  bound_service_account_namespaces=airflow \
  alias_name_source=serviceaccount_name \
  token_policies=airflow-team \
  token_ttl=15m token_max_ttl=1h
```

`alias_name_source=serviceaccount_name` — имя alias-а в Vault будет `airflow/<имя
ServiceAccount>`, а не UID: привязка к команде переживёт пересоздание ServiceAccount.
`bound_service_account_names='*'` безопасно: ServiceAccount без сущности команды
(scheduler, webserver, triggerer) войдёт, но не прочитает ничего. Для дополнительной
защиты вместо `*` можно перечислить ServiceAccount-ы подов задач команд.

### 1.5. Сущность команды

Это единственное, что заводится в Vault на каждую команду (кроме её секретов):
сущность с `metadata team=<команда>` и alias — ServiceAccount подов задач команды.

```bash
ACC=$(vault read -field=accessor sys/auth/kubernetes)
vault write identity/entity/name/team-mdm metadata=team=mdm
ID=$(vault read -field=id identity/entity/name/team-mdm)
vault write identity/entity-alias name=airflow/airflow-worker canonical_id="$ID" mount_accessor="$ACC"
```

На этапе 1 alias — общий ServiceAccount `airflow-worker`; на этапе 2 — отдельный
ServiceAccount подов задач команды (`airflow/airflow-worker-mdm`). Администраторы секретов
привязываются так же: сущность `team-mdm-admin` с `metadata team=mdm`, alias — их
LDAP-группа или OIDC-учётка (или группа Vault с `metadata team=mdm`).

Проверка: под токеном пода задачи `vault token lookup` показывает `policies [airflow-team
default]`, `vault kv get airflow/mdm/...` работает, `vault kv get airflow/<другая
команда>/...` — `403 permission denied`.

## 2. Образ Airflow

Модулю `vault_db` нужны `hvac` (клиент Vault) и провайдер PostgreSQL. Провайдер уже
есть в `bi_prod_requirements.txt`, добавьте `hvac`. Версию возьмите из
constraints-файла Airflow 2.10.3 для вашей версии Python, чтобы не сломать остальные
зависимости:

```bash
curl -s https://raw.githubusercontent.com/apache/airflow/constraints-2.10.3/constraints-3.11.txt \
  | grep -E '^hvac=='
```

и закрепите её в файле: `hvac==<версия>`.

Сам модуль — папка [lib/vault_db/](../lib/vault_db/) этого репозитория. Положите её в
образ и добавьте в `PYTHONPATH`, например в Dockerfile образа:

```dockerfile
COPY --chown=airflow:root lib/vault_db/ /opt/airflow/lib/vault_db/
ENV PYTHONPATH="/opt/airflow/lib:${PYTHONPATH}"
```

Пересоберите образ так же, как собираете его сейчас, и опубликуйте с новым тегом.
Проверка в собранном образе:

```bash
docker run --rm <registry>/airflow:<новый-тег> python -c "import hvac, vault_db; print('ok')"
```

## 3. Helm values

Переменные Vault получают **только поды задач** (`workers.env` попадает в шаблон пода
KubernetesExecutor). Scheduler и webserver в Vault не ходят, secrets backend не
настраивается.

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
    - name: VAULT_ADDR
      value: https://vault.vault.svc:8200
    - name: VAULT_CACERT
      value: /etc/ssl/vault/ca.crt
    - name: VAULT_AUTH_METHOD
      value: kubernetes
    - name: VAULT_AUTH_ROLE
      value: airflow-worker
    - name: VAULT_KV_MOUNT
      value: airflow
    - name: VAULT_KV_PREFIX
      value: mdm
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

- `VAULT_AUTH_ROLE` — роль из шага 1.4. Токен ServiceAccount модуль читает сам из
  `/var/run/secrets/kubernetes.io/serviceaccount/token`. Если Kubernetes auth включён по
  другому пути (шаг 1.3), добавьте `VAULT_AUTH_MOUNT`.
- `VAULT_KV_PREFIX` — папка команды в Vault. Её задаёт окружение пода, а не DAG (на
  этапе 2 — политика кластера). Если указать
  чужую папку, Vault ответит 403: команду он определяет по ServiceAccount.
- `VAULT_CACERT` — CA-сертификат Vault, если сертификат выпущен внутренним УЦ. Секрет
  создаётся так: `kubectl -n airflow create secret generic vault-ca --from-file=ca.crt=<файл>`.
  Если сертификат Vault публично доверенный, уберите `VAULT_CACERT`, `extraVolumes` и
  `extraVolumeMounts`. `REQUESTS_CA_BUNDLE` для этого не используйте: он заменит
  корневые сертификаты для всех HTTPS-запросов в задачах.
- Имена ключей (`workers.env`, `workers.extraVolumes` и т. д.) сверьте с вашей
  версией чарта: `helm show values apache-airflow/airflow --version <версия-чарта>`.
  Если у вас в values уже есть `workers.env` или `config`, добавьте к ним, а не заменяйте.

Применение:

```bash
helm upgrade airflow apache-airflow/airflow -n airflow \
  --version <текущая-версия-чарта> -f values.yaml
```

Шаг 3 ничего не ломает: существующие DAG-и по-прежнему берут соединения из метабазы,
пока их не перевели на `vault_db` (шаг 4).

### Проверка входа в Vault

Заведите в Vault секрет для учётки, которая уже есть в базе (шаг 8), и проверьте из
временного пода с ServiceAccount и окружением пода задачи (или задачей тестового DAG-а):

```bash
kubectl -n airflow exec -it <под-задачи> -- python -c "
from vault_db import postgres_hook
print(postgres_hook(server='<сервер>', database='<база>', login='<учётка>').get_first('SELECT current_user'))"
```

В аудит-логе Vault должны появиться запросы `auth/kubernetes/login` и
`airflow/data/mdm/<сервер>/<база>/<учётка>`.

## 4. Перенос соединений из метабазы в Vault

Соединение PostgreSQL раскладывается по пути: `host` → сервер, `schema` → база,
`login` → учётка. В секрете остаются `password`, `port` и `conn_type`. Переносятся только
соединения с заполненными `host`, `schema`, `login` и `password`.

Указывайте в `--conn-id` только соединения PostgreSQL: скрипт перенесёт соединение
любого типа, но `vault_db` пока умеет только `postgres_hook`.

Перенос скриптом [scripts/migrate_connections.py](../scripts/migrate_connections.py):
ему нужен доступ к метабазе (под scheduler), библиотека `hvac` (есть в образе после
шага 2) и токен администратора секретов команды: вход через LDAP/OIDC, политика
`airflow-team-admin`, сущность с `team=mdm` (шаг 1.5).

```bash
kubectl -n airflow cp scripts/migrate_connections.py <под-scheduler>:/tmp/migrate_connections.py

kubectl -n airflow exec -it <под-scheduler> -- env \
  VAULT_ADDR=https://vault.vault.svc:8200 VAULT_TOKEN=<токен-администратора-секретов> \
  REQUESTS_CA_BUNDLE=<путь к CA Vault в поде, если нужен> \
  python /tmp/migrate_connections.py --team mdm --conn-id pg_bi_mdm --conn-id ... --dry-run
```

Для каждого соединения скрипт печатает путь в Vault и вызов, который нужно подставить в
DAG вместо `conn_id`:

```text
[dry-run] pg_bi_mdm -> airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner: password=***, conn_type=postgres, port=5432
        в DAG: postgres_hook(server='CLSBINDB02', database='bi_datamart_prod_01', login='svc_ddaa_owner')
```

Порядок:

1. `--dry-run`: посмотреть, что будет записано.
2. Без `--dry-run`: скопировать в Vault. Соединения остаются и в метабазе.
3. Перевести DAG-и, которые используют эти соединения, на `vault_db`:

   ```python
   # было
   hook = PostgresHook(postgres_conn_id="pg_bi_mdm")
   # стало
   from vault_db import postgres_hook
   hook = postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")
   ```

   Операторы, которые принимают только `conn_id` (например, `SQLExecuteQueryOperator`),
   замените задачей `@task`, которая вызывает `postgres_hook`.
4. Проверить DAG-и: запросы видны в аудит-логе Vault, в логе задачи пароль — `***`.
5. С `--delete`: скопировать ещё раз и удалить из метабазы.

Токен администратора не оставляйте в истории shell и в поде: используйте токен
своего входа (LDAP/OIDC) с коротким сроком жизни (`token_ttl=1h` у метода входа).
Токен, созданный под root через `vault token create -policy=airflow-team-admin`, не
привязан к сущности: шаблонная политика ему ничего не даст.

## 5. Убрать доступ к секретам в Airflow

1. **Метабаза.** Проверьте, что в ней не осталось паролей PostgreSQL:

   ```sql
   SELECT conn_id, conn_type FROM connection WHERE password IS NOT NULL AND password <> '';
   ```

   В результате могут остаться соединения других типов, которые `vault_db` пока не
   поддерживает. Соединения без пароля (например, `spark_default`) можно оставить.

2. **Переменные окружения.** Уберите `AIRFLOW_CONN_*` с паролями из values и
   Kubernetes Secrets: они видны всем, у кого есть `kubectl exec`.

3. **Airflow RBAC.** У ролей команд заберите права на Connections и Variables
   (Security → List Roles): `can_read`, `can_edit`, `can_create`, `can_delete` на
   `Connections` и `Variables`. Полный доступ — только у роли `Admin`
   платформенной команды.

4. **Kubernetes RBAC.** `kubectl exec` в поды задач и создание подов в namespace
   Airflow дают доступ к токену ServiceAccount и, значит, к секретам в Vault. Оставьте
   эти права только платформенной команде.

## 6. Проверка

| Что проверяем | Как |
|---|---|
| В метабазе нет паролей PostgreSQL | SQL-запрос из шага 5 не возвращает соединений `postgres` |
| Пароли берутся из Vault | В аудит-логе Vault есть `airflow/data/mdm/<сервер>/<база>/<учётка>` от роли `airflow-worker` |
| Пароль маскируется | DAG с `print(postgres_hook(...).connection.password)` выводит `***` |
| Незаведённую учётку Vault не выдаёт | `postgres_hook` с учёткой без секрета падает с `vault_db.SecretNotFound` |
| Scheduler и webserver не ходят в Vault | В их подах нет переменных `VAULT_*`, их ServiceAccount не привязаны к сущности команды |
| Аудит пишется | `tail /vault/logs/audit.log` на сервере Vault |

## 7. Откат

DAG-и после шага 4 берут пароли из Vault, поэтому откат делается в обратном порядке:

1. Вернуть соединения в метабазу из Vault (для каждого секрета):

   ```bash
   vault kv get -format=json airflow/mdm/<сервер>/<база>/<учётка>   # data.data: password, port
   airflow connections add <conn_id> --conn-type postgres \
     --conn-host <сервер> --conn-schema <база> --conn-login <учётка> \
     --conn-port <port> --conn-password '<password>'
   ```

   Команду `airflow connections add` выполнять в поде scheduler или в разовом поде с
   образом Airflow (ей нужно около 400 МБ памяти сверх процесса scheduler).
2. Вернуть в DAG-ах `conn_id` вместо `postgres_hook(...)`.
3. Вернуть в values прежний тег образа и удалить переменные `VAULT_*` из
   `workers.env`, выполнить `helm upgrade`.

Пока не выполнен шаг 4 с `--delete`, соединения остаются в метабазе и достаточно
пунктов 2 и 3.

## 8. Добавить новый секрет

Администратор секретов команды (политика `airflow-team-admin`, сущность с `team=mdm`):

```bash
vault kv put airflow/mdm/<сервер>/<база>/<учётка> password='<пароль>' port=5432
```

Или в UI Vault: Secrets → airflow → mdm → Create secret, путь
`<сервер>/<база>/<учётка>`, поля `password` и, если порт не 5432, `port`.

В Airflow ничего менять не нужно: DAG вызывает
`postgres_hook(server="<сервер>", database="<база>", login="<учётка>")`, и под задачи
читает секрет при каждом вызове. Если та же учётка нужна в другой базе или на другом
сервере, заводится отдельный секрет. Пароль меняется новой версией секрета
(`vault kv put` с тем же путём) одновременно со сменой пароля в базе.

## Этап 2: разделение по командам

Как в песочнице этого репозитория (см. [README.md](../README.md), «Как задача получает
ServiceAccount команды»). При KubernetesExecutor граница между командами — ServiceAccount
пода задачи. DAG может сам задать параметры своего пода
(`executor_config={"pod_override": ...}`), поэтому ServiceAccount команды должна
выставлять и проверять платформа, а не DAG.

1. **ServiceAccount на команду.** В namespace Airflow — `airflow-worker-mdm`,
   `airflow-worker-<команда>`, без Role/RoleBinding (никаких прав в Kubernetes).
2. **Политика кластера** [config/airflow_local_settings.py](../config/airflow_local_settings.py)
   (Helm: `airflowLocalSettings`):
   - `task_policy` по папке DAG-а (`dags/<команда>/`) **заменяет `executor_config`
     целиком**: ServiceAccount команды, метки `airflow-team`, `vault-client=true`,
     `VAULT_KV_PREFIX`. У mapped-задач (`.expand()`) — через `partial_kwargs`;
   - `pod_mutation_hook` в scheduler — последняя проверка перед созданием пода: команда
     DAG-а берётся из метабазы по `dag_id`, ServiceAccount и `VAULT_KV_PREFIX` пода
     должны ей соответствовать, иначе под не создаётся.
   Папку DAG-ов политика берёт из `[core] dags_folder`, поэтому подходит и для git-sync
   (`/opt/airflow/dags/repo/dags`). DAG-и вне `dags/<команда>/` отклоняются. На время
   переезда можно задать всем компонентам (`env` в values)
   `AIRFLOW_ALLOW_DAGS_WITHOUT_TEAM=true`: такие DAG-и работают как раньше под
   `airflow-worker`. Полной изоляции команд в этом режиме нет: `airflow-worker` вправе
   создавать поды, после переезда переменную убрать.

   Проверка: [scripts/test_pod_policy.py](../scripts/test_pod_policy.py) (запуск — в его
   описании).
3. **Отдельный DAG processor** (`dagProcessor.enabled: true`). Код DAG-файлов
   выполняется при разборе; если разбор идёт в scheduler, у которого есть права
   создавать поды, код может создать под с чужим ServiceAccount напрямую. У
   ServiceAccount DAG processor прав на поды нет. Проверка:
   `kubectl auth can-i create pods -n airflow --as=system:serviceaccount:airflow:airflow-dag-processor` → `no`.
4. **NetworkPolicy** в namespace Vault: от подов Airflow пускать к Vault только поды с
   меткой `vault-client=true`. Vault не публиковать через NodePort / hostPort на узлах
   кластера Airflow: под может прийти к нему через адрес узла в обход NetworkPolicy.
5. **Vault.** Роль и политики не меняются. На каждую команду — папка
   `airflow/<команда>/` и сущность `team-<команда>` (`metadata team=<команда>`) с
   alias-ом `airflow/airflow-worker-<команда>` (шаг 1.5). Alias сущности `team-mdm`
   переносится с общего `airflow/airflow-worker` на `airflow/airflow-worker-mdm`, после
   чего ServiceAccount `airflow-worker` из чарта не читает ничего.
6. **Kubernetes RBAC для людей.** Кто может создать под с ServiceAccount
   `airflow-worker-mdm` (kubectl, CI), тот получает секреты mdm. Создание подов и
   `exec` в namespace Airflow — только платформенная команда.
7. **Доступ к коду DAG-ов.** Кто может положить файл в `dags/<команда>/`, тот получает
   секреты этой команды. Права на папки DAG-ов (Git, CODEOWNERS, ревью) разделяются
   по командам.
8. **Ротация паролей.** Регулярная смена паролей в базе и в Vault; дальше — Database
   Secrets Engine (Vault сам меняет пароль или выдаёт временную учётку).

Для prod на KubernetesExecutor достаточно пунктов 1–4.
