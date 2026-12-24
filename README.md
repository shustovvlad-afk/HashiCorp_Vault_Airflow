# Airflow + HashiCorp Vault: песочница

## Формат Secret Engine — обновление 24.12.2026

По договорённости с DevOps применяется `платформа/окружение/тип кластера/секрет команды`.
Эта схема заменяет прежнюю адресацию `<команда>/<сервер>/<база>/<учётка>` в песочнице.
`prod` здесь — согласованное имя пути; БД остаётся локальной тестовой `vault_test`.

| Путь KV v2 (mount `airflow`) | Учётка | Префикс сущности и пода |
|---|---|---|
| `airflow/prod/mdm/mdm-superapp` | `mdm_reader` | `prod/mdm/mdm` |
| `airflow/prod/mdm/aioffice-superapp` | `ai_office_reader` | `prod/mdm/aioffice` |
| `airflow/prod/mdm/mdm-datamart` | `svc_ddaa_owner`, демонстрационный пароль | `prod/mdm/mdm` |

В секрете теперь поля `host`, `database`, `login`, `password`, `port`, `conn_type`.
`postgres_hook(server, database, login)` читает секрет с суффиксом `superapp` и проверяет
совпадение сервера, базы и учётки. Для другого секрета передать `secret_name="datamart"`
или свой суффикс. Полный путь: `airflow/<VAULT_KV_PREFIX>-<secret_name>`.

ServiceAccount команды не меняется. `task_policy` задаёт `VAULT_KV_PREFIX` из
`VAULT_PREFIXES`, `pod_mutation_hook` сверяет его с командой. Сущности команд и их
администраторов получают `metadata.secret_prefix`; общие политики разрешают только
`airflow/data/{{identity.entity.metadata.secret_prefix}}-*`. Значение `metadata.team`
сохраняется. Старые пути, другая команда, среда и кластер не разрешены.

Администраторы секретов могут видеть имена секретов обеих команд через `list` для
навигации UI, но читать и изменять — только свои. У подов задач права `list` нет.
Пароли не меняются, новых учётных записей БД не создаётся. После проверки новые значения
сверены со старыми; последние версии старых секретов удалены через `vault kv delete`
(мягкое удаление). История сохранялась до перезапуска dev-Vault при усилении защиты
24.12.2026; после перезапуска восстановлены только текущие секреты из `.env`.
Общая политика старые пути не разрешает.
Историю, утраченную при перезапуске dev-Vault, через `vault kv undelete` восстановить нельзя.

Добавление команды требует согласованных изменений `TEAMS` и `VAULT_PREFIXES` в
`config/airflow_local_settings.py`, `TEAMS` и `case` в `vault/init.sh`, ServiceAccount
в `k8s/airflow/base.yaml`, роли в `docker/airflow/init.sh`, папки DAG-ов и тестов.
В `scripts/migrate_connections.py` добавить команду в `choices` и соответствие префикса.
Префиксы команд должны быть уникальны и не пересекаться (`mdm-*`, `aioffice-*`).

Перенос соединений: `migrate_connections.py --team mdm --conn-id my_pg --secret-name superapp`.
Без `--secret-name` суффикс равен `conn_id`. Скрипт использует CAS=0: существующий секрет
не перезаписывается. `--delete` удаляет соединение из метабазы только после успешной записи.

Развёртывание: `./scripts/k8s_up.sh`, затем оба демо-DAG-а и `./scripts/check_sandbox.sh`
без проброса Vault. Локальный тест: `python scripts/test_vault_db.py`.
Проверки включают доступ к своей БД, отказ другой команде/среде/кластеру/старым путям,
политику подов, маскирование и аудит. Для первичного создания таблиц —
`./scripts/setup_team_tables.sh` (на существующей БД пароль берётся из прежнего `.env`).

Проверка 24.12.2026: оба TO BE DAG-а успешны, `check_sandbox.sh` — 50 OK / 1 FAIL.
Оставшийся FAIL — демонстрационное AS IS-соединение `pg_bi_mdm` в метабазе с учёткой
`vault_test_user`. Оно сохранено для сравнения; критерий отсутствия паролей в метабазе
не выполнен, пока этот пример включён. Проверки выполнены без проброса Vault UI.

## Защита контейнеров Vault — 24.12.2026

Сервер Vault и Job `vault-init` работают с UID/GID 10001, `runAsNonRoot`,
`RuntimeDefault` seccomp, без capabilities и повышения привилегий; корневая
файловая система доступна только для чтения. Сервер запускается напрямую через
`vault server -dev -dev-no-store-token`: entrypoint образа с операциями chown/setcap
не используется, dev-токен не записывается в домашний каталог. Аудит пишется в
`emptyDir` `/vault/logs`, доступ к нему обеспечивает `fsGroup: 10001`.

Перед перезапуском журнал аудита сохранён на Mac в
`logs/security/vault-audit-before-hardening-20261224.jsonl` (вне Git).
После изменения оба TO BE DAG-а успешны, проверка песочницы — 50 OK / 1 FAIL
(прежний AS IS). Trivy: 15 замечаний — 3 HIGH, 5 MEDIUM, 7 LOW.
Это результат проверки файлов проекта, а не образов и всего кластера.

## Защита метабазы PostgreSQL — 24.12.2026

В `k8s/airflow/base.yaml` задан запуск без root под штатным UID/GID 70 образа
`postgres:16-alpine`. Владелец существующих данных сохранён. Включены seccomp
`RuntimeDefault`, запрет повышения привилегий, drop ALL capabilities и корневая
файловая система только для чтения. Запись доступна в прежний PVC данных и отдельные
`emptyDir` для `/var/run/postgresql` (16Mi) и `/tmp` (64Mi); `fsGroup: 70` даёт доступ
к этим томам. Лимиты CPU/памяти сохранены.

Проверены первичная инициализация на временном томе и запуск с существующим PVC;
идентификатор кластера БД до и после совпал, `airflow db check` успешен.
Trivy по файлам проекта: 0 HIGH, 2 MEDIUM, 3 LOW. Не подавлены оставшиеся проверки:
KSV-0020/KSV-0021 (UID/GID PostgreSQL ниже 10000), KSV-0125 (реестр образов Vault),
DS-0026 (Docker HEALTHCHECK). Переход PostgreSQL на другой UID требует отдельной
миграции владельца данных и проверки совместимости образа.

## Docker HEALTHCHECK — 24.12.2026

В образ добавлена штатная проверка `airflow db check`: интервал 60 секунд,
таймаут 30 секунд, начальный период 60 секунд, 3 неудачи до статуса unhealthy.
Вывод команды скрыт, чтобы диагностические строки подключения не сохранялись
в Docker health log. Проверяется только доступность метабазы: это не подтверждает
работоспособность scheduler, webserver или DAG processor. Для компонентов в
Kubernetes используются отдельные probes; Docker HEALTHCHECK их не заменяет.

Trivy по файлам проекта после этого изменения: 0 HIGH, 2 MEDIUM, 2 LOW.
Остаются KSV-0125 для двух образов Vault и KSV-0020/KSV-0021 для PostgreSQL.

## Доверенный реестр песочницы — 24.12.2026

По решению владельца проекта источник Vault остаётся официальным
`docker.io/hashicorp/vault:1.18`. Полное имя задано в обоих манифестах Vault и
скрипте импорта образов. Это тот же источник, что прежнее `hashicorp/vault:1.18`;
версия образа не менялась. Работающий Vault ради изменения записи имени не
перезапускался; полное имя будет применено при следующем развёртывании.

`trivy.yaml` загружает `config/trivy/registries.yaml` с разрешённым для песочницы
доменом `docker.io`. Правило KSV-0125 включено: проверка с
`untrusted.example.invalid/hashicorp/vault:1.18` по-прежнему выдаёт замечание.
Эта настройка проверяет домен реестра, а не издателя, подпись или безопасность
образа; она не является политикой реестров production и не ограничивает Kubernetes
на уровне admission. Правила не добавлялись в ignore.

Сканирование запускать **из корня проекта** (в копии `arhitecture` — из
`Airflow_vault`), чтобы загрузились конфигурация и относительный путь к данным:

```bash
trivy fs --scanners vuln,misconfig --skip-dirs .git,keys,logs,infosec --skip-files .env .
```

Результат с согласованным списком: 0 HIGH, 0 MEDIUM, 2 LOW — KSV-0020/KSV-0021
для штатного UID/GID 70 PostgreSQL. Без этой конфигурации стандартный список Trivy
снова выдаст два KSV-0125 для Docker Hub.

## PostgreSQL с UID/GID 10001 — 24.12.2026

Этот шаг заменяет прежний UID/GID 70. Образ `vault-airflow-postgres:16-alpine`
собирается из `docker/postgres/Dockerfile` на базе `postgres:16-alpine`: меняются
только системные UID/GID пользователя postgres и владельцы каталогов образа.
Сборка останавливается, если исходные UID/GID не равны 70 или 10001 уже занят.
Пакеты PostgreSQL не обновляются отдельно. В образе есть `pg_isready` HEALTHCHECK.
`scripts/k8s_up.sh` собирает и импортирует этот образ; манифест метабазы задаёт
runAsUser/runAsGroup/fsGroup 10001. Остальные ограничения контейнера сохранены.

Для нового пустого PVC инициализация проходит автоматически. **Существующий PVC
с владельцем 70 нужно перенести до применения нового манифеста**: иначе PostgreSQL
не сможет открыть каталог данных. На текущем Mac перенос уже выполнен.

Порядок переноса и отката:

1. Проверить отсутствие выполняющихся DAG-ов, сохранить прежний Deployment и
   количество реплик компонентов Airflow. Остановить scheduler, DAG processor и
   webserver, дождаться удаления их подов.
2. Зафиксировать `system_identifier` PostgreSQL и число строк в основных таблицах;
   остановить метабазу и дождаться удаления её пода.
3. В одноразовом административном поде смонтировать **только PVC airflow-db** в
   `/data`. Проверить, что `/data/pgdata` — реальный каталог с `PG_VERSION`, без
   симлинков, и все его объекты принадлежат 70:70. Менять владельца только внутри
   этого каталога, не переходя на другие файловые системы: 70:70 → 10001:10001.
   Поду на время операции нужны UID 0 и capabilities CHOWN/DAC_READ_SEARCH;
   токен ServiceAccount не монтируется, root filesystem read-only, ресурсы ограничены.
4. Применить новый Deployment, проверить готовность БД и совпадение идентификатора
   и числа строк. Вернуть прежнее количество реплик Airflow, проверить DAG-и.
5. При сбое остановить метабазу, вернуть владельца 70:70 тем же ограниченным
   способом, восстановить прежний Deployment и реплики. После завершения удалить
   административный под. Не оставлять root-под или root initContainer в развёртывании.

Это перенос владельца файлов, а не миграция схемы или паролей. На Mac до переноса
проверены запуск нового образа с пустым томом и SELECT 1. При переносе существующей
БД совпали system_identifier и числа строк в dag, dag_run, task_instance, connection,
ab_user. Рабочие материалы операции находятся на Mac в `/tmp/postgres-uid-*` и
не содержат дампа базы или значений паролей; `/tmp` не является постоянным архивом.

Trivy по файлам проекта с согласованным списком реестров: **0 замечаний**.
Это не проверка CVE всех пакетов образов, всего кластера или гарантия полной безопасности.

## Текущее устройство песочницы

| Компонент | Реализация |
|---|---|
| Airflow | 2.8.4, Python 3.9, KubernetesExecutor |
| Helm-чарт | Чарт сообщества `airflow-stable/airflow` 8.9.0 |
| Кластер / namespace / релиз | k3d `vault-airflow` / `mdm-airflow` / `airflow` |
| Vault | `docker.io/hashicorp/vault:1.18`, dev, namespace `vault`, ClusterIP |
| Метабаза Airflow | `vault-airflow-postgres:16-alpine`, UID/GID 10001, PVC `airflow-db` |
| БД задач | PostgreSQL на хосте, локальная тестовая `vault_test` |

Зафиксированный ориентир prod — Airflow 2.10.3 / Python 3.9 и тот же чарт 8.9.0.
Это не подтверждение текущего состояния production. Версии кода песочницы не меняются
при обновлении документации. Репозиторий prod `git.bi.group/mdm/airflow/airflow` — только чтение.

### Структура секретов и подключение

```text
Secrets / airflow /             KV v2 mount, платформа
  prod /                        окружение (имя пути песочницы)
    mdm /                       тип кластера
      mdm-superapp              команда MDM, mdm_reader
      aioffice-superapp         команда AI Office, ai_office_reader
      mdm-datamart              демонстрационный секрет MDM
```

Поля: `host`, `database`, `login`, `password`, `port`, `conn_type`.
Хост, база и логин не кодируются в пути; модуль сверяет их с аргументами DAG.

```python
from vault_db import postgres_hook

hook = postgres_hook(server="host.docker.internal", database="vault_test", login="mdm_reader")
row = hook.get_first("SELECT value FROM mdm.mdm_data LIMIT 1")
```

По умолчанию используется `secret_name="superapp"`. Для `mdm-datamart`:

```python
hook = postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01",
                     login="svc_ddaa_owner", secret_name="datamart")
```

Datamart содержит придуманный пароль и не предназначен для подключения к production.
Если меняются `PG_HOST`, `MDM_PG_USER` или `AI_OFFICE_PG_USER`, необходимо согласованно
изменить несекретные константы в демо-DAG-ах: сейчас хост и логины заданы там явно.

### Идентичности и права

| Команда | ServiceAccount | VAULT_KV_PREFIX и metadata.secret_prefix |
|---|---|---|
| mdm | airflow-worker-mdm | prod/mdm/mdm |
| ai_office | airflow-worker-ai-office | prod/mdm/aioffice |

Роль Kubernetes auth `airflow-worker` и политики `airflow-team` / `airflow-team-admin`
общие. Политика чтения: `airflow/data/{{identity.entity.metadata.secret_prefix}}-*`.
`metadata.team` сохраняется, но не определяет путь в шаблоне политики.
Администраторы видят имена соседних секретов для навигации UI, читают и меняют только
свой префикс. У подов задач права list нет. Полные политики — [vault/policies](vault/policies/).

`dag_policy` определяет команду по `dags/<team>/`, `task_policy` заменяет
`executor_config`, а `pod_mutation_hook` сверяет ServiceAccount, метку команды и
префикс с командой DAG-а в метабазе. Режим `AIRFLOW_ALLOW_DAGS_WITHOUT_TEAM=true`
в песочнице не включается: стандартный ServiceAccount шаблона вправе создавать поды.

У scheduler и webserver **общий ServiceAccount `airflow` с правами на поды** — так
устроен используемый чарт 8.9.0. В шаблоне пода он заменяется политикой на ServiceAccount
команды. DAG processor использует отдельный ServiceAccount без прав на поды и без
смонтированного токена. Scheduler работает со `standalone_dag_processor=True`.

NetworkPolicy Vault разрешает вход от подов `vault-client=true` в namespace `mdm-airflow`
и от подов namespace `vault` (включая `vault-init`). Обычные scheduler, webserver и
DAG processor не имеют доступа к Vault по этому правилу. Переменные `VAULT_*` при этом
присутствуют в общем окружении чарта; Secrets Backend не настроен.

**Граница доверия:** это не гарантия полной изоляции недоверенных авторов DAG.
Airflow 2.x использует общую метабазу, доступную коду DAG; из неё же хук читает
`DagModel.fileloc`. Тесты подтверждают конкретные отказы, а не защиту от любого
произвольного кода. Авторы DAG и платформенная команда должны соответствовать
согласованной модели доверия. См. [модель безопасности Airflow 2.8.4](https://airflow.apache.org/docs/apache-airflow/2.8.4/security/security_model.html).

### Что внутри

| Файлы | Назначение |
|---|---|
| `scripts/k8s_up.sh`, `scripts/k8s_down.sh` | Создание, обновление, остановка и удаление k3d |
| `k8s/airflow/`, `docker/airflow/` | Airflow, метабаза, конфигурация чарта, образ и роли UI |
| `docker/postgres/Dockerfile` | Образ метабазы с UID/GID 10001 |
| `k8s/vault/`, `vault/init.sh`, `vault/policies/` | Dev-Vault, инициализация и общие политики |
| `lib/vault_db/` | Чтение именованного секрета, проверка полей, подключение и отзыв токена |
| `config/airflow_local_settings.py` | Политики команды и проверки подов |
| `dags/mdm/`, `dags/ai_office/` | TO BE и отдельный демонстрационный AS IS |
| `scripts/check_sandbox.sh`, `scripts/test_*.py` | Функциональные проверки |
| `scripts/airflow_cli.sh`, `scripts/migrate_connections.py` | Административный под и перенос соединений |
| `scripts/setup_team_tables.sh`, `scripts/setup_vault_test_db.sh` | Учётки и таблицы TO BE / AS IS на тестовом PostgreSQL |

## Быстрый старт

Нужны Docker Desktop, k3d, kubectl, helm и свой PostgreSQL на хосте. Узел k3d ограничен
4 ГБ, API — порт 6550, Airflow UI — 8080. Развёртывание выполняется на Mac через SSH;
SFTP используется только для файлов, см. [AGENTS.md](AGENTS.md).

```bash
./scripts/bootstrap_env.sh
```

Задайте в `.env` параметры PostgreSQL и проверьте все пароли. Bootstrap генерирует
технические ключи и пароли БД, но **не меняет** значения `AIRFLOW_ADMIN_PASSWORD`,
`AIRFLOW_TEAM_PASSWORD`, `VAULT_TEAM_ADMIN_PASSWORD` из шаблона. UI опубликован в локальной
сети: смена пароля не ограничивает сетевую доступность. Настройте доступ сети отдельно.

Текущий init задаёт одинаковый `VAULT_TEAM_ADMIN_PASSWORD` обоим администраторам Vault,
а `AIRFLOW_TEAM_PASSWORD` — обоим пользователям Airflow. Это ограничение демонстрации:
разделение политик не изолирует людей, знающих общий пароль. Оно не считается исправленным
обновлением этой документации. Для промышленного внедрения нужны разные/персональные
идентичности и согласованный способ входа.

```bash
./scripts/k8s_up.sh
kubectl config use-context k3d-vault-airflow
./scripts/setup_team_tables.sh
```

Проверяйте `kubectl config current-context` перед CLI и тестами: в отличие от k8s_up.sh,
часть служебных скриптов использует текущий context. В `.env` `PG_HOST` — адрес PostgreSQL,
как его видят поды; он записывается в поле host секрета, а не в его путь.

**Повторный запуск:** k8s_up.sh перезаписывает три демонстрационных секрета и userpass-пароли
из `.env`. Изменения этих секретов в UI Vault не являются устойчивым источником истины.
При смене пароля учётки БД сначала согласуйте `.env`, БД и Vault. Нельзя считать обычное
повторное развёртывание операцией, не затрагивающей секреты.

После перезапуска dev-Vault данные в памяти потеряны; восстановить конфигурацию и текущие
демонстрационные секреты можно через `./scripts/k8s_up.sh vault`. История версий и аудит
на emptyDir не переживают пересоздание пода. Дополнительные секреты нужно восстанавливать
из отдельно управляемого источника, init создаёт только три описанных примера.

После изменения образа/политик/values выполните `./scripts/k8s_up.sh`. DAG-и берутся из
тома `./dags`, логи — из `./logs`. Старый PVC PostgreSQL требует предварительной миграции
UID/GID, описанной выше; смена образа сама не переносит права.

## Демо и проверки

Airflow: http://localhost:8080. Vault UI — только временный проброс:

```bash
kubectl --context k3d-vault-airflow -n vault port-forward svc/vault 8200:8200
```

Остановите проброс перед проверками. Через `host.docker.internal:8200` он позволяет
подам обойти NetworkPolicy даже при прослушивании 127.0.0.1. Постоянно публиковать Vault
на порту компьютера нельзя. Команды Vault выполняются через `kubectl -n vault exec`.

```bash
A="kubectl --context k3d-vault-airflow -n mdm-airflow exec deploy/airflow-dag-processor -c airflow-dag-processor --"
$A airflow dags unpause mdm_to_be
$A airflow dags unpause ai_office_to_be
$A airflow dags trigger mdm_to_be
$A airflow dags trigger ai_office_to_be
# Дождаться завершения обоих запусков в UI.
./scripts/check_sandbox.sh
python scripts/test_vault_db.py
```

MDM и AI Office читают свои таблицы; тесты проверяют отказы на чужую команду, среду,
кластер, старые пути и подмену ServiceAccount. Не меняйте исторические результаты тестов
на новые названия путей: актуальный результат фиксируется отдельным запуском.

Последний зафиксированный прогон 24.12.2026: оба TO BE DAG-а успешны, 50 OK / 1 FAIL.
FAIL связан с намеренно сохранённым AS IS `pg_bi_mdm`. Ошибки выполнения команд,
сбор старых логов и отсутствие привязки аудита к конкретному запуску — ограничения
текущего check_sandbox.sh; итог не является полным аудитом изоляции.

### AS IS

`dags/mdm/as_is.py` использует соединение `pg_bi_mdm` из метабазы. В песочнице оно
подключается к `vault_test` под `vault_test_user`; его таблицу и учётку создаёт
`./scripts/setup_vault_test_db.sh`. Соединение заведено отдельно для демонстрации и не
создаётся автоматически при обычном запуске проекта. Пока оно существует, критерий
«в метабазе нет паролей» не выполнен. Состояние Fernet проверяется отдельно; bootstrap
генерирует ключ для новой установки, поэтому утверждать, что ключ всегда пуст, нельзя.

Удаление примера — отдельная административная операция по поручению владельца:

```bash
./scripts/airflow_cli.sh -- airflow connections delete pg_bi_mdm
```

## Как с этим работать

### Добавить доступ к базе

Администратор команды создаёт секрет `airflow/prod/mdm/mdm-<суффикс>` либо
`airflow/prod/mdm/aioffice-<суффикс>` с полями host, database, login, password, port,
conn_type. В UI: Secrets → airflow → prod → mdm → Create secret. Пароль не помещается
в DAG, shell history или Git. DAG передаёт соответствующий `secret_name`.
Политика разрешает все суффиксы своей команды; новый секрет не требует новой политики.
Поведение init для трёх демонстрационных имён описано выше.

### Перенести существующее соединение

В административном поде, с токеном администратора **нужной команды**, выполнить:

```bash
./scripts/airflow_cli.sh VAULT_TOKEN="$T" -- python - --team mdm --conn-id my_pg --secret-name my-pg --dry-run < scripts/migrate_connections.py
./scripts/airflow_cli.sh VAULT_TOKEN="$T" -- python - --team mdm --conn-id my_pg --secret-name my-pg < scripts/migrate_connections.py
```

`T` — заранее полученный краткоживущий токен человека; не выводите и не сохраняйте его
в документацию. Вызов для DAG печатает сам мигратор, включая secret_name. Без
`--secret-name` имя равно conn_id. Переносятся только заполненные подключения;
поддерживаемый модулем тип — PostgreSQL, дополнительные параметры Connection.extra
мигратор не сохраняет.

**CAS=0:** существующий секрет не перезаписывается. Поэтому повторный запуск с
`--delete` после предварительного копирования завершится конфликтом и не удалит
соединение. `--delete` работает при первичной успешной записи в ещё не существующий
путь. После проверки скопированного секрета удаление исходного соединения нужно выполнять
отдельно, с проверкой работоспособности DAG, резервной копией и разрешением владельца.
Не отключайте CAS ради повторного запуска и не удаляйте секрет, чтобы обойти конфликт.

### Добавить команду

Согласованно обновляются:

1. `config/airflow_local_settings.py`: TEAMS и VAULT_PREFIXES.
2. `k8s/airflow/base.yaml`: ServiceAccount без прав на поды.
3. `vault/init.sh`: TEAMS и case для secret_prefix, сущности пода и администраторов.
4. `docker/airflow/init.sh`: роль и пользователь Airflow.
5. `scripts/migrate_connections.py`: choices и соответствие префикса.
6. Папка DAG-ов, примеры и проверки изоляции.

Префиксы должны быть уникальны и не перекрываться. Роль и политики Vault остаются общими.
Новые реальные учётные записи БД создаются только по поручению владельца.

## Границы решения и материалы

- Статические пароли доступны коду своей задачи. Маскирование скрывает точное значение,
  но не предотвращает преобразование или вывод другим способом.
- Database Secrets Engine и автоматическая ротация пока не реализованы.
- Пользователи UI, авторы DAG и администраторы платформы — разные роли доверия.
- Сканирование файлов не заменяет сканирование образов, итоговых Helm-манифестов и
  работающего кластера. Gitleaks по истории не сканирует локальные игнорируемые секреты.
- Для остановки — `./scripts/k8s_down.sh`; `./scripts/k8s_down.sh delete` удаляет кластер
  и метабазу, поэтому не является обычным перезапуском.

[Архитектура](doc/airflow_vault_architecture.html) · [План внедрения в prod](doc/prod_install.md) ·
[Исторический протокол 15.12.2026](doc/meeting_2026-12-15.md).
