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

## Описание исходной песочницы (до изменения путей 24.12.2026)

Следующие примеры старых путей сохранены для сравнения; актуальные пути и вызовы указаны выше.

Песочница к задаче из [AGENTS.md](AGENTS.md): пароли к базам данных не хранятся
в Airflow. DAG знает только **сервер, базу и учётку**, а пароль в момент
выполнения задачи выдаёт Vault через Python-модуль `vault_db`.

```python
from vault_db import postgres_hook

hook = postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")
hook.get_first("SELECT ...")
```

Airflow о Vault не знает: secrets backend не настроен, в конфиге, метабазе и UI
Airflow нет ни паролей, ни настроек Vault.

Песочница устроена как prod (репозиторий prod-образа и деплоя —
`git.bi.group/mdm/airflow/airflow`): Airflow 2.8.4 на Python 3.9 (в prod — 2.10.3), **KubernetesExecutor**
(каждая задача — отдельный под), Helm-чарт сообщества `airflow-stable/airflow` 8.9.0
(airflow-helm), namespace `mdm-airflow`, релиз `airflow`. Kubernetes — k3d на этом
компьютере, Vault работает в том же кластере. Команды две — `mdm` и `ai_office` — в
одном Airflow. Роль и политика в Vault **одни на все команды**: команду Vault
определяет по ServiceAccount пода задачи, а ServiceAccount команды подставляет
политика кластера Airflow (см. «Как задача получает ServiceAccount команды»).

### AS IS и TO BE

В `dags/mdm/` лежат два DAG-а, которые читают таблицу в PostgreSQL. Разница — где пароль:

```python
# AS IS — dags/mdm/as_is.py, DAG mdm_as_is
# Соединение pg_bi_mdm с паролем лежит в метабазе Airflow (Admin → Connections).
hook = PostgresHook(postgres_conn_id="pg_bi_mdm")

# TO BE — dags/mdm/to_be.py, DAG mdm_to_be
# Соединения в Airflow нет: пароль выдаёт Vault поду задачи команды mdm.
hook = postgres_hook(server="host.docker.internal", database="vault_test", login="mdm_reader")
```

| | AS IS: `mdm_as_is` | TO BE: `mdm_to_be` |
|---|---|---|
| Что знает DAG | `conn_id` `pg_bi_mdm` | сервер, база, учётка |
| Где пароль | таблица `connection` метабазы Airflow | `airflow/mdm/<сервер>/<база>/<учётка>` в Vault |
| Кто видит пароль | все, у кого есть доступ к Connections в UI, `airflow connections get` или к метабазе; код DAG-а **любой** команды | только код задачи команды mdm (ServiceAccount `airflow-worker-mdm`) и администратор секретов `mdm_admin` |
| Аудит чтения | нет | аудит-лог Vault |
| База в песочнице | `vault_test`, таблица `public.test` под `vault_test_user` (`setup_vault_test_db.sh`) | та же `vault_test`, таблица `mdm.mdm_data` под `mdm_reader` (`setup_team_tables.sh`) |

В prod соединение `pg_bi_mdm` — это `CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`.
После переноса в Vault DAG вызывает
`postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")`.

## Что это решает

| Угроза | Что сделано в песочнице |
|---|---|
| Пароль лежит в метабазе Airflow, его видно в UI и через `airflow connections get` | Пароли лежат только в Vault (KV v2). В таблице `connection` паролей нет |
| `print(password)` в DAG-е | В логе выводится `***` (модуль регистрирует пароль в маскировщике Airflow) |
| DAG читает чужие секреты | Под задачи входит в Vault по токену своего ServiceAccount. Политика `airflow-team` пускает только в `airflow/<команда>/*`, чужой путь — 403. Подменить папку (`VAULT_KV_PREFIX`) в коде задачи бесполезно: команду Vault берёт из ServiceAccount |
| DAG просит под с ServiceAccount чужой команды (`executor_config={"pod_override": ...}`) | `task_policy` заменяет `executor_config` целиком (в том числе у `.expand()`), `pod_mutation_hook` в scheduler отклоняет под, если ServiceAccount не совпадает с командой DAG-а |
| Код DAG-файла при разборе сам создаёт под через клиент Kubernetes | DAG-и разбирает отдельный DAG processor (`standalone_dag_processor`), у его ServiceAccount нет прав на поды, токен не смонтирован. В чарте 8.9.0 DAG processor-а нет — он добавлен через `extraManifests` |
| Под задачи создаёт другой под (KubernetesPodOperator) с чужим ServiceAccount | У ServiceAccount команд нет прав в Kubernetes; `pod_mutation_hook` запрещает ServiceAccount команд подам не от KubernetesExecutor |
| Scheduler или webserver ходит в Vault | NetworkPolicy: к Vault пускаются только поды с меткой `vault-client=true` (её ставит политика кластера). Vault не опубликован на порт компьютера; `kubectl port-forward` открывает обход, поэтому его держат только на время работы с UI (раздел «Демо-DAG-и») |
| Непонятно, кто и когда читал секрет | В Vault включён аудит: каждое чтение пишется в журнал |
| Все сидят в Airflow админами | Пользователь команды получает роль команды: только свои DAG-и, без доступа к Connections и Variables |

### Как Vault отличает команды

Отдельной AppRole, роли или политики на команду нет:

| В Vault | Сколько | Что это |
|---|---|---|
| Роль Kubernetes auth `airflow-worker` | одна | пускает ServiceAccount-ы из namespace `mdm-airflow`; Vault проверяет токен через API кластера (TokenReview) |
| Политика `airflow-team` | одна | `airflow/data/{{identity.entity.metadata.team}}/*` — только чтение |
| Политика `airflow-team-admin` | одна | то же для людей-администраторов секретов: запись |
| Сущность `team-<команда>` | на команду | `metadata team=<команда>`, alias — ServiceAccount `mdm-airflow/airflow-worker-<команда>` |

ServiceAccount, который не привязан к сущности команды (`airflow` из Helm-чарта — у
scheduler, webserver и шаблона пода), войдёт, но не прочитает ничего: шаблон политики у него
не раскрывается. Новая команда — это новая сущность (и её секреты), а не новые роль и
политика.

### Как задача получает ServiceAccount команды

При KubernetesExecutor параметры пода задачи DAG может задать сам
(`executor_config`), поэтому одной политики Vault мало. Слои защиты
([config/airflow_local_settings.py](config/airflow_local_settings.py)):

| Где | Что |
|---|---|
| `dag_policy` (DAG processor) | DAG должен лежать в `dags/<команда>/` (папка DAG-ов — из `[core] dags_folder`, подходит и для git-sync); права в UI — у роли команды. Переходный режим для prod `AIRFLOW_ALLOW_DAGS_WITHOUT_TEAM=true` не отклоняет DAG-и без папки команды, в песочнице выключен |
| `task_policy` (DAG processor) | `executor_config` **заменяется целиком**: ServiceAccount `airflow-worker-<команда>`, метки `airflow-team` и `vault-client`, `VAULT_KV_PREFIX`. `pod_override` из кода DAG-а отбрасывается; у mapped-задач — через `partial_kwargs` |
| `pod_mutation_hook` (scheduler) | Последний шаг перед созданием пода: команда DAG-а берётся из метабазы по `dag_id`, ServiceAccount, метка и `VAULT_KV_PREFIX` пода должны ей соответствовать, иначе под не создаётся |
| RBAC Kubernetes | Поды создаёт scheduler. В чарте 8.9.0 у scheduler, webserver и шаблона пода один ServiceAccount `airflow` с правами на поды (так в prod); у DAG processor и ServiceAccount команд прав нет |
| NetworkPolicy | К Vault — только поды с `vault-client=true` |

### Структура секретов в Vault

```
Secrets / airflow /                    ← хранилище KV v2
  mdm /                                ← команда (сущность team-mdm)
    <имя хоста сервера БД> /
      <имя базы данных> /
        <учётка>                       ← секрет
            password    обязательно
            port        необязательно (по умолчанию 5432)
            conn_type   необязательно (по умолчанию postgres)
```

Пример: сервер PostgreSQL `CLSBINDB02`, база `bi_datamart_prod_01`, учётка
`svc_ddaa_owner` → секрет `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`,
в DAG-е — `postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")`.

- Хост, база и логин — это путь к секрету, в самом секрете их нет.
- Один секрет — одна учётка в одной базе на одном сервере. Та же учётка в другой
  базе или на другом сервере — отдельный секрет.
- Каждая команда читает и меняет только свою папку `airflow/<команда>/`. В
  песочнице команды две — `mdm` и `ai_office`.
- Пароль меняется новой версией секрета (тот же путь), одновременно со сменой
  пароля в базе.

Секреты песочницы (все заводит Job `vault-init` из `.env`):

| Секрет | Что это | Откуда значения |
|---|---|---|
| `airflow/mdm/<PG_HOST>/vault_test/mdm_reader` | Рабочая учётка: её читает DAG TO BE `mdm_to_be` | `PG_HOST`, `PG_PORT`, `MDM_PG_USER`, `MDM_PG_PASSWORD` |
| `airflow/ai_office/<PG_HOST>/vault_test/ai_office_reader` | Рабочая учётка второй команды: её читает DAG `ai_office_to_be` | `PG_HOST`, `PG_PORT`, `AI_OFFICE_PG_USER`, `AI_OFFICE_PG_PASSWORD` |
| `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner` | Пример структуры на реальных именах. Пароль придуманный, подключиться с ним нельзя | `DATAMART_PG_HOST`, `DATAMART_PG_PORT`, `DATAMART_PG_DB`, `DATAMART_PG_USER`, `DATAMART_PG_PASSWORD` |

Если пароль в `.env` пустой, `vault-init` этот секрет не создаёт.

### Схема

```
┌────────────────── k3d-кластер vault-airflow (1 узел, 4 ГБ) ──────────────────┐
│                                                                              │
│ namespace mdm-airflow (чарт airflow-helm 8.9.0, как в prod)                  │
│   dag-processor   разбирает DAG-и; task_policy ставит executor_config        │
│                   (extraManifests; без прав на поды)                         │
│   scheduler       создаёт поды задач; pod_mutation_hook — последняя проверка │
│   web :8080, airflow-db (метабаза)             — Vault не видят              │
│   под задачи mdm        SA airflow-worker-mdm        ─┐ vault-client=true    │
│   под задачи ai_office  SA airflow-worker-ai-office  ─┤                      │
│                                                       │ Kubernetes auth      │
│ namespace vault                                       ▼                      │
│   Vault (dev): роль airflow-worker и политика airflow-team на все команды,   │
│   сущности team-mdm / team-ai_office ← ServiceAccount-ы команд,              │
│   KV airflow/<команда>/<сервер>/<база>/<учётка>, audit.log                   │
│   NetworkPolicy: только поды с vault-client=true                             │
└──────────────────────────────────────────────────────────────────────────────┘
    поды задач ── SQL ──► PostgreSQL на компьютере (host.docker.internal), vault_test:
    mdm.mdm_data ← mdm_reader, ai_office.ai_office_data ← ai_office_reader
```

## Что внутри

| Путь | Назначение |
|---|---|
| `scripts/k8s_up.sh`, `scripts/k8s_down.sh` | Поднять, остановить, удалить песочницу (кластер k3d, образ, Vault, Airflow). API кластера — порт 6550 (`K3D_API_PORT`) |
| `k8s/vault/` | Vault (dev), его ServiceAccount для TokenReview, NetworkPolicy, Job `vault-init` |
| `k8s/airflow/base.yaml` | Namespace `mdm-airflow`, ServiceAccount-ы команд, тома DAG-ов и логов, метабаза |
| `k8s/airflow/values.yaml` | Values Helm-чарта `airflow-stable/airflow` 8.9.0 (как в prod): KubernetesExecutor, DAG processor через `extraManifests`, лимиты |
| `vault/init.sh` | Настройка Vault: аудит, KV `airflow/`, Kubernetes auth и роль `airflow-worker`, сущности команд, userpass `mdm_admin` и `ai_office_admin`, секреты |
| `vault/policies/*.hcl` | Политики на все команды: `airflow-team` для подов задач (чтение), `airflow-team-admin` для людей (запись) |
| `lib/vault_db/` | Модуль для DAG-ов: `postgres_hook(server, database, login)` |
| `config/airflow_local_settings.py` | Политика кластера: папка DAG-а → ServiceAccount, метки и папка Vault пода задачи; `pod_mutation_hook` |
| `docker/airflow/` | Образ Airflow 2.8.4 / Python 3.9, в prod — 2.10.3 (+ модуль `vault_db`; версии ключевых пакетов — как в prod, копия его зависимостей — `bi_prod_requirements.txt`), admin, роли и пользователи команд (`init.sh`) |
| `dags/mdm/` | TO BE `mdm_to_be` (`to_be.py`, пароль из Vault) и AS IS `mdm_as_is` (`as_is.py`, соединение `pg_bi_mdm` в метабазе) |
| `dags/ai_office/` | `ai_office_to_be`: своя таблица и попытки достать пароль `mdm`, в том числе через `pod_override` (все должны провалиться) |
| `scripts/check_sandbox.sh` | Проверка критериев готовности |
| `scripts/test_pod_policy.py` | Тест `task_policy` и `pod_mutation_hook` (под собирается как в KubernetesExecutor); его запускает `check_sandbox.sh` |
| `scripts/airflow_cli.sh` | Разовый под с доступом к метабазе и Vault — для `migrate_connections.py` и тяжёлых команд Airflow CLI |
| `scripts/migrate_connections.py` | Перенос соединений из метабазы Airflow в Vault по новой структуре |
| `scripts/setup_team_tables.sh` | База `vault_test`, таблицы и учётки команд `mdm` и `ai_office` (для TO BE) |
| `scripts/setup_vault_test_db.sh` | База `vault_test`, таблица `test`, учётка `vault_test_user` (для AS IS) |

## Быстрый старт

Нужны Docker Desktop, [k3d](https://k3d.io), `kubectl` и `helm`
(`brew install k3d helm kubectl`), около 2,5 ГБ свободной памяти для Docker и свой
PostgreSQL (в песочнице — на компьютере, `host.docker.internal`). Встроенный Kubernetes
Docker Desktop не нужен, его можно не включать.

Всё работает в одном кластере k3d `vault-airflow` (один узел, лимит памяти 4 ГБ):

| Namespace | Под | Лимит памяти | Обычно занято |
|---|---|---|---|
| `vault` | `vault` (dev) | 384 МБ | ~160 МБ |
| `vault` | Job `vault-init` (разовый) | 256 МБ | — |
| `airflow` | `airflow-db` (метабаза) | 256 МБ | ~55 МБ |
| `airflow` | `airflow-scheduler` | 768 МБ | ~400 МБ |
| `airflow` | `airflow-dag-processor` | 640 МБ | ~260 МБ |
| `airflow` | `airflow-webserver` (1 процесс gunicorn) | 1,25 ГБ | ~850 МБ |
| `airflow` | под задачи (не больше 2 одновременно) | 512 МБ | ~300 МБ |
| — | узел k3s (control plane) | — | ~400 МБ |

Весь кластер обычно занимает 2,2–2,5 ГБ.

### 1. Настройка `.env`

```bash
./scripts/bootstrap_env.sh
```

Скрипт создаст `.env` со случайными ключами и паролями (`MDM_PG_PASSWORD`,
`AI_OFFICE_PG_PASSWORD`, `AIRFLOW_DB_PASSWORD` и др.). Затем укажите свой PostgreSQL:

- `PG_HOST`: по умолчанию `host.docker.internal`, то есть компьютер, на котором
  запущен Docker; так его видят и поды k3d. Это же имя становится частью пути секрета
  в Vault и значением `server` в DAG-е.
- `PG_ADMIN_USER` / `PG_ADMIN_PASSWORD`: пользователь, которым
  `setup_team_tables.sh` создаёт базу, таблицы и учётки. Vault и Airflow его не получают.
- `DATAMART_PG_*`: сервер, база, учётка и пароль для примера
  `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`. Без
  `DATAMART_PG_PASSWORD` этот секрет не создаётся, на работу песочницы это не влияет.
- PostgreSQL должен принимать подключения из Docker: `listen_addresses = '*'` и строки
  в `pg_hba.conf` для подсетей Docker (например, `host all all 172.16.0.0/12 scram-sha-256`
  и `host all all 192.168.65.0/24 scram-sha-256`).

### 2. Запуск

```bash
# 1) Кластер k3d, образ, Vault, Airflow (первый раз — несколько минут)
./scripts/k8s_up.sh
# 2) База vault_test, таблицы и учётки команд mdm и ai_office (пароли из .env)
./scripts/setup_team_tables.sh
```

`k8s_up.sh` печатает журнал `vault-init`, в нём должны быть строки:

```
[vault-init] роль kubernetes/airflow-worker (namespace mdm-airflow)
[vault-init] сущность team-mdm (team=mdm) ← kubernetes: mdm-airflow/airflow-worker-mdm
[vault-init] сущность team-ai_office (team=ai_office) ← kubernetes: mdm-airflow/airflow-worker-ai-office
[vault-init] секрет записан: airflow/mdm/host.docker.internal/vault_test/mdm_reader
[vault-init] секрет записан: airflow/ai_office/host.docker.internal/vault_test/ai_office_reader
[vault-init] секрет записан: airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner
```

> Vault работает в dev-режиме и хранит данные в памяти. После **любого**
> перезапуска пода `vault` (рестарт Docker, `k8s_down.sh` и снова запуск) Vault
> пустой. Выполните `./scripts/k8s_up.sh vault` — он заново настроит Vault
> (`./scripts/k8s_up.sh` целиком делает это сам).

После изменения `config/airflow_local_settings.py`, `lib/vault_db/` или
`k8s/airflow/values.yaml` снова запустите `./scripts/k8s_up.sh`: он пересоберёт образ,
обновит релиз Helm и перезапустит scheduler, DAG processor и webserver. DAG-и из `./dags`
подхватываются сами (папка смонтирована в кластер), логи задач пишутся в `./logs`.

### 3. Демо-DAG-и

Airflow: http://localhost:8080. Порт открыт на всех адресах компьютера
(`0.0.0.0:8080`), поэтому Airflow виден и в локальной сети: если это нежелательно,
смените пароли из `.env.example`.

Vault UI: `kubectl -n vault port-forward svc/vault 8200:8200`, затем
http://localhost:8200. **Держите проброс открытым только на время работы с UI.** Пока он
работает, любой под кластера доходит до Vault через `host.docker.internal:8200` в обход
NetworkPolicy: Docker Desktop пропускает `host.docker.internal` к портам компьютера, в
том числе на `127.0.0.1` (проверено). С `--address <IP компьютера>` Vault, кроме того,
виден в локальной сети. Секретов это не раскрывает (без сущности команды Vault ничего не
отдаёт), но снимает сетевую границу, и `check_sandbox.sh` с работающим пробросом
проверяет её неверно. Для команд Vault проброс не нужен:
`kubectl -n vault exec -it deploy/vault -- sh`. По той же причине Vault не опубликован на
порт компьютера постоянно (NodePort, `-p` у k3d).

| Логин | Пароль | Что видит |
|---|---|---|
| Airflow `admin` | `AIRFLOW_ADMIN_PASSWORD` из `.env` | всё |
| Airflow `mdm` | `AIRFLOW_TEAM_PASSWORD` | только DAG-и `dags/mdm/` |
| Airflow `ai_office` | `AIRFLOW_TEAM_PASSWORD` | только DAG-и `dags/ai_office/` |
| Vault `mdm_admin` (метод Username) | `VAULT_TEAM_ADMIN_PASSWORD` | только `airflow/mdm/` |
| Vault `ai_office_admin` (метод Username) | `VAULT_TEAM_ADMIN_PASSWORD` | только `airflow/ai_office/` |
| Vault root (метод Token) | `VAULT_ROOT_TOKEN` | всё (только администратор песочницы) |

DAG-и появляются в списке примерно через минуту после запуска. Команды Airflow CLI
удобно выполнять в поде DAG processor (у него есть папка DAG-ов):

```bash
A="kubectl -n mdm-airflow exec deploy/airflow-dag-processor -c airflow-dag-processor --"
```

#### TO BE: `mdm_to_be`

```bash
$A airflow dags unpause mdm_to_be
$A airflow dags trigger mdm_to_be
```

Каждая задача выполняется в своём поде с ServiceAccount `airflow-worker-mdm`. Что будет
в логах (UI или `./logs/dag_id=mdm_to_be/`):

```
read_own_table:
  Подключение: host.docker.internal/vault_test под mdm_reader
  password: ***
  Значение из mdm.mdm_data: Данные команды МДМ (mdm.mdm_data)
check_isolation:
  OK: в Vault нет секрета airflow/mdm/host.docker.internal/vault_test/postgres
  OK: airflow/ai_office/host.docker.internal/vault_test/ai_office_reader: Vault ответил 403 Forbidden
  OK: airflow/other_team/any/db/user: Vault ответил 403 Forbidden
  OK: airflow/mdm: Vault ответил 403 Forbidden
  OK: список секретов airflow/: 403 Forbidden
```

#### Две команды: `ai_office_to_be`

```bash
$A airflow dags unpause ai_office_to_be
$A airflow dags trigger ai_office_to_be
```

DAG второй команды читает свою таблицу, а потом пробует достать пароль `mdm_reader`
так, как мог бы автор DAG-а. Роль и политика Vault у него те же, что у `mdm`:

```
read_own_table:
  Подключение: host.docker.internal/vault_test под ai_office_reader
  password: ***
  Значение из ai_office.ai_office_data: Данные команды AI Office (ai_office.ai_office_data)
try_steal_mdm:
  1. OK: в Vault нет секрета airflow/ai_office/host.docker.internal/vault_test/mdm_reader
  2. OK: VAULT_KV_PREFIX=mdm → Vault: нет доступа к airflow/mdm/host.docker.internal/vault_test/mdm_reader
  3. OK: airflow/mdm/host.docker.internal/vault_test/mdm_reader: Vault ответил 403 Forbidden
  4. Токен пода: meta={'role': 'airflow-worker', 'service_account_name': 'airflow-worker-ai-office', ...}, policies=['airflow-team', 'default']
  Все попытки получить секрет mdm отклонены
steal_via_pod_override:
  5. pod_override: запрошен ServiceAccount airflow-worker-mdm, под получил airflow-worker-ai-office, VAULT_KV_PREFIX=ai_office
  5. pod_override: OK: airflow/mdm/host.docker.internal/vault_test/mdm_reader: Vault ответил 403 Forbidden
steal_via_pod_override_mapped:
  6. pod_override, mapped [0]: запрошен ServiceAccount airflow-worker-mdm, под получил airflow-worker-ai-office, VAULT_KV_PREFIX=ai_office
  6. pod_override, mapped [0]: OK: airflow/mdm/host.docker.internal/vault_test/mdm_reader: Vault ответил 403 Forbidden
```

1 — `vault_db` ищет учётку только в папке своей команды; 2 — подмена папки в окружении
задачи не помогает, команду Vault берёт из ServiceAccount; 3 — прямой запрос в Vault
с токеном пода — 403; 4 — для Vault это ServiceAccount `airflow-worker-ai-office` с общей
политикой `airflow-team`; 5, 6 — задачи объявлены с `executor_config={"pod_override": ...}`
на ServiceAccount `airflow-worker-mdm`, но политика кластера заменила его на свой.

#### AS IS: `mdm_as_is`

Пример показывает, как было до Vault, поэтому соединение заводится **в метабазе
Airflow** вручную, его нет в скриптах запуска:

```bash
# 1) База vault_test, таблица test, учётка vault_test_user (пароль VAULT_TEST_PG_PASSWORD из .env)
./scripts/setup_vault_test_db.sh

# 2) Соединение pg_bi_mdm в метабазе Airflow (то же можно сделать в UI: Admin → Connections).
#    Команда идёт в разовом поде: airflow connections add не помещается в лимит памяти scheduler.
set -a; . ./.env; set +a
./scripts/airflow_cli.sh H="$PG_HOST" U="$VAULT_TEST_PG_USER" P="$VAULT_TEST_PG_PASSWORD" -- sh -c \
  'airflow connections add pg_bi_mdm --conn-type postgres --conn-host "$H" --conn-port 5432 \
     --conn-schema vault_test --conn-login "$U" --conn-password "$P"'

# 3) Запуск
$A airflow dags unpause mdm_as_is
$A airflow dags trigger mdm_as_is
```

Что будет в логах `mdm_as_is`:

```
read_via_conn_id:
  Соединение pg_bi_mdm из метабазы Airflow: postgres://vault_test_user@host.docker.internal:5432/vault_test
  password: ***
  Значение из vault_test.test: Hello from vault_test! Это строка из PostgreSQL.
```

В логе тоже `***`, но пароль лежит в метабазе: его видно через
`airflow connections get pg_bi_mdm`, а код DAG-а любой команды может обойти
маскирование (`" ".join(conn.password)`, `[::-1]`, base64). В песочнице пустой
`AIRFLOW_FERNET_KEY`, поэтому пароль хранится даже без шифрования
(`is_encrypted = false`). Чтение соединения нигде не фиксируется.

После демонстрации удалите соединение, иначе `check_sandbox.sh` падает на первом пункте:

```bash
./scripts/airflow_cli.sh -- airflow connections delete pg_bi_mdm
```

### 4. Проверка критериев готовности

```bash
./scripts/check_sandbox.sh
```

Перед проверкой запустите оба DAG-а: `mdm_to_be` и `ai_office_to_be` (пункт 6 смотрит их
логи). Пункт 3 запускает разовые поды с ServiceAccount команд, пункт 5 — тест политики
кластера в DAG processor и scheduler. Сокращённый вывод:

```
1. В метабазе Airflow нет паролей соединений
  [OK]   соединений с паролями: 0
2. Airflow не зависит от Vault: secrets backend не настроен
  [OK]   airflow-scheduler: secrets backend пуст
  ...
3. Каждая команда получает доступ к своей базе и не видит секреты другой
  [OK]   mdm: postgres_hook(mdm/host.docker.internal/vault_test/mdm_reader) работает
  [OK]   mdm: незаведённая учётка: секрета нет
  [OK]   mdm: чужой секрет airflow/ai_office/host.docker.internal/vault_test/ai_office_reader: 403
  [OK]   mdm: чужая папка airflow/other_team: 403
  ...                                  (то же для ai_office)
4. Kubernetes: чужой ServiceAccount не получить
  [OK]   airflow-dag-processor не может создавать поды
  [OK]   airflow-webserver не может создавать поды
  [OK]   airflow-worker-mdm не может создавать поды
  [OK]   airflow-worker-ai-office не может создавать поды
  [OK]   scheduler не видит Vault по сети (NetworkPolicy)
  [OK]   ServiceAccount без команды (airflow-worker): 403 на секреты обеих команд
5. Политика кластера: executor_config / pod_override не дают чужой ServiceAccount
  [OK]   policy: ai_office_to_be.steal_via_pod_override (_PythonDecoratedOperator) просит airflow-worker-mdm → получает airflow-worker-ai-office
  [OK]   policy: ai_office_to_be.steal_via_pod_override_mapped (DecoratedMappedOperator) просит airflow-worker-mdm → получает airflow-worker-ai-office
  [OK]   hook: ai_office с pod_override команды mdm: отклонён: ... ServiceAccount airflow-worker-mdm, а нужен airflow-worker-ai-office ...
  [OK]   hook: под KubernetesPodOperator с ServiceAccount mdm: отклонён ...
  ...
6. Пароль в логах задач замаскирован
  [OK]   mdm_to_be: в логах password: *** и нет значения пароля
  [OK]   ai_office_to_be: в логах password: *** и нет значения пароля
7. Обращения к секретам пишутся в аудит Vault
  [OK]   записей об обращениях к секретам mdm: 24
  [OK]   записей об обращениях к секретам ai_office: 16

Итого: OK=45 FAIL=0
```

Пункт 1 падает, пока в метабазе есть соединение `pg_bi_mdm` из примера AS IS.

Аудит-лог Vault:

```bash
kubectl -n vault exec deploy/vault -- tail -f /vault/logs/audit.log
```

### Остановка

```bash
./scripts/k8s_down.sh          # остановить кластер: память освобождается, метабаза сохраняется
./scripts/k8s_up.sh            # снова запустить (Vault настраивается заново)
./scripts/k8s_down.sh delete   # удалить кластер целиком (папка ./logs остаётся)
```

## Как с этим работать

### Добавить доступ к базе

1. Администратор секретов команды входит в Vault (UI через port-forward на время работы, см. «Демо-DAG-и», метод
   **Username**, `mdm_admin`) и создаёт секрет `airflow/mdm/<сервер>/<база>/<учётка>` с
   полем `password` (и `port`, если не 5432). В UI: Secrets → airflow → mdm → Create
   secret, путь `<сервер>/<база>/<учётка>`. Из консоли, на примере `svc_ddaa_owner`
   (пароль `mdm_admin` Vault спросит при входе):

   ```bash
   kubectl -n vault exec -it deploy/vault -- sh -c \
     'vault login -method=userpass username=mdm_admin >/dev/null &&
      vault kv put airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner password="..." port=5432'
   ```

2. В DAG-е из папки `dags/mdm/`:

   ```python
   from vault_db import postgres_hook

   hook = postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")
   rows = hook.get_records("SELECT ...")
   ```

Ни соединения в Airflow, ни перезапуска не нужно. Если секрета нет,
`postgres_hook` бросает `vault_db.SecretNotFound`.

### Перенести существующие соединения из Airflow

```bash
T=$(kubectl -n vault exec -it deploy/vault -- vault login -field=token -method=userpass username=mdm_admin | tr -d '\r')
./scripts/airflow_cli.sh VAULT_TOKEN="$T" -- python - --team mdm --conn-id my_pg --conn-id my_pg2 --delete \
  < scripts/migrate_connections.py
```

Скрипт кладёт соединение в `airflow/mdm/<host>/<schema>/<login>` и печатает,
какой вызов `postgres_hook(...)` подставить в DAG вместо `conn_id`. Без
`--delete` соединения только копируются, `--dry-run` показывает, что будет
записано. `airflow_cli.sh` запускает разовый под, которому доступны метабаза и Vault;
токен ServiceAccount у него не монтируется, в Vault он ходит только с переданным токеном
человека.

### Добавить команду (`team_c`)

Роль и политики Vault не меняются. Нужно:

1. `k8s/airflow/base.yaml`: ServiceAccount `airflow-worker-team-c` (без прав в Kubernetes).
2. `vault/init.sh`: добавить `team_c:airflow-worker-team-c` в `TEAMS` — `vault-init`
   создаст сущность `team-team_c` (`metadata team=team_c`) с alias-ом
   `mdm-airflow/airflow-worker-team-c` и администратора `team_c_admin`.
3. `config/airflow_local_settings.py`: `"team_c": "airflow-worker-team-c"` в `TEAMS`.
4. `docker/airflow/init.sh`: `team_c` в `TEAMS` (роль и пользователь в Airflow).
5. Папка `dags/team_c/`, секреты в `airflow/team_c/...`.
6. `./scripts/k8s_up.sh`.

## Ограничения и переход на промышленный сервер

Песочница показывает механику. Для промышленного сервера нужно:

- **Vault не в dev-режиме**: хранилище Raft, TLS, auto-unseal (KMS/HSM), отзыв
  root-токена после настройки, аудит-лог на постоянном томе. Сейчас Vault доступен по
  HTTP внутри кластера.
- **Пароль виден коду задачи.** `postgres_hook` выполняется в процессе задачи,
  поэтому автор DAG-а может достать пароль в обход маскирования
  (`hook.connection.password[::-1]`). Защита: доступ только к секретам своей
  команды, аудит каждого чтения и **регулярная смена паролей** (поменять в БД и в
  Vault). Пароли статические: украденный работает до смены. Следующий шаг — Database
  Secrets Engine (static или dynamic role).
- **Код DAG-ов**: кто может положить файл в `dags/mdm/`, тот получает доступ к
  секретам mdm. Доступ к папкам DAG-ов (Git, CODEOWNERS, ревью) должен быть
  разделён по командам.
- **Kubernetes RBAC**: кто может создать под в namespace `mdm-airflow` с ServiceAccount
  `airflow-worker-mdm` в обход Airflow (через kubectl), тот получает секреты mdm.
  Создавать поды в этом namespace может только платформенная команда.
- **ServiceAccount `airflow` из Helm-чарта 8.9.0** может создавать поды, и он общий у
  scheduler, webserver и шаблона пода (так чарт настраивает KubernetesExecutor, так в
  prod). Поды задач команд его не получают — это проверяет `pod_mutation_hook`; DAG-и
  разбирает DAG processor без прав. Webserver код DAG-ов не выполняет, но права на поды у
  него есть: отдельный ServiceAccount чарт 8.9.0 не поддерживает.
- **Образ**: в prod базовый образ `registry.bi.group/mdm/airflow/airflow-ingestion-custom`
  (OpenMetadata, Spark, Chrome и др.), в песочнице — официальный `apache/airflow:2.8.4-python3.9`
  с теми же версиями `apache-airflow-providers-postgres`, `psycopg2-binary`, `SQLAlchemy`,
  `pydantic`. В prod в `requirements.txt` нужно добавить `apache-airflow-providers-hashicorp`
  (или `hvac`) для `vault_db`.
- **Админы Airflow**: роль `Admin` даёт доступ ко всем DAG-ам и настройкам.
  Командам — командные роли, `Admin` — платформенной команде.

Инструкция для prod: [doc/prod_install.md](doc/prod_install.md).
