# AGENTS.md

## Задача

Защитить учётные данные в Apache Airflow с помощью HashiCorp Vault.

## Проблема

В Airflow есть **соединения** (Connections). В них хранятся логины и пароли
к внешним системам: базам данных, API, хранилищам и т. д.

Сейчас пароль из соединения может достать любой, кто может запустить код в
Airflow: достаточно вывести его в лог через `print()` (или через
`BaseHook.get_connection(...).password`, переменные окружения, UI, CLI
`airflow connections get`).

Условия эксплуатации:

- Airflow работает на **промышленном (production) сервере**.
- Администраторами Airflow являются **несколько команд**.
- Любой администратор или автор DAG-а может увидеть чужие пароли.

## Цель

Использовать возможности HashiCorp Vault, чтобы:

1. Учётные данные **не хранились в метабазе Airflow** (таблица `connection`)
   и не были видны в UI и CLI Airflow.
2. Каждая команда имела доступ **только к своим секретам** (разграничение по
   политикам Vault).
3. Утечка пароля через `print()`/логи была **бесполезна или быстро
   обнаруживалась**: короткоживущие (динамические) учётные данные, ротация,
   аудит.

## Важное ограничение

Если только перенести соединения в Vault (Secrets Backend), проблема `print()`
не решится полностью. Код DAG-а во время выполнения всё равно получает пароль в
открытом виде и может его вывести. Поэтому решение должно сочетать несколько
мер, а не только смену места хранения.

## Что нужно сделать

1. **Vault как Secrets Backend для Airflow**
   - Подключить `airflow.providers.hashicorp.secrets.vault.VaultBackend`.
   - Хранить соединения и переменные в KV v2 (например,
     `airflow/<team>/connections/<conn_id>`).
   - Авторизация Airflow в Vault: AppRole или Kubernetes auth, **не** root-токен
     и не статический токен в конфиге.
2. **Разграничение по командам**
   - Отдельный путь в Vault и отдельная политика для каждой команды.
   - Отдельная роль/идентичность для воркеров каждой команды (отдельные
     очереди или пулы воркеров, либо отдельные инстансы Airflow), чтобы DAG
     одной команды не мог прочитать секреты другой.
3. **Динамические секреты** (где возможно)
   - Database Secrets Engine (PostgreSQL / Oracle / MSSQL и т. д.):
     учётка создаётся на время задачи с коротким TTL и отзывается после.
   - Для остальных систем: регулярная ротация статических паролей.
4. **Маскирование и аудит**
   - Включить маскирование секретов в логах Airflow
     (`[core] hide_sensitive_var_conn_fields`, `sensitive_var_conn_names`).
   - Включить audit device в Vault: кто, когда и какой секрет читал.
5. **Убрать секреты из Airflow**
   - Перенести существующие соединения в Vault и удалить их из метабазы.
   - Ограничить права в Airflow RBAC: просмотр и редактирование Connections
     только у тех, кому это действительно нужно.
6. **Документация**
   - Инструкция по развёртыванию и настройке (Vault, политики, auth-методы,
     конфиг Airflow).
   - Пример DAG-а, который использует соединение из Vault.
   - Порядок добавления новой команды и нового секрета.

## Критерии готовности

- В таблице `connection` метабазы Airflow нет паролей.
- DAG команды A не может прочитать секреты команды B (проверено тестом).
- Пароль, выведенный в лог, маскируется (`***`).
- Динамические учётки БД истекают после окончания задачи / TTL.
- Каждое обращение к секрету записывается в аудит-лог Vault.
- Есть документация и рабочий пример.

## Стек

- Apache Airflow 2.x + `apache-airflow-providers-hashicorp`
- HashiCorp Vault (KV v2, Database Secrets Engine, AppRole/Kubernetes auth,
  audit device)
- Python

## SFTP и развёртывание через SSH

Актуальная метабаза песочницы (24.12.2026): образ `vault-airflow-postgres:16-alpine`
из `docker/postgres/Dockerfile`, пользователь postgres с UID/GID 10001.
`scripts/k8s_up.sh` собирает и импортирует этот образ. Существующий PVC на Mac уже
переведён с владельца 70:70 на 10001:10001. Не возвращать старый образ/UID без
обратного переноса прав; для других существующих PVC порядок миграции — в README.
Одноразовый root-под обслуживания после переноса удаляется и не входит в манифесты.

- Локальный каталог проекта: `D:\WORK\AIRFLOW\airflow_vault\HashiCorp_Vault_Airflow`.
- SFTP: `sftp -P 2222 sustovvladimir@192.168.0.102`. Корневой каталог `/`
  этого SFTP-подключения соответствует именно каталогу данного проекта на Mac:
  в нём находятся `AGENTS.md`, `README.md`, `config/`, `dags/`, `docker/`,
  `k8s/`, `lib/`, `scripts/`, `vault/` и `doc/`. Это корень проекта в SFTP,
  а не корень файловой системы macOS.
- Параметры SFTP хранятся в локальном `.env`: `SFTP_HOST`, `SFTP_PORT`,
  `SFTP_USER`; параметры SSH — `SSH_HOST`, `SSH_USER`, `SSH_PASSWORD`.
  Пароли и токены не выводить и не коммитить. Папка `keys/` с SSH-ключами
  исключена из Git и Docker build context.
- На Mac установлен Git, каталог проекта также привязан к Git-репозиторию.
  Перед синхронизацией файлов или операциями Git проверять на Mac текущую ветку,
  `git status` и `git remote -v`, чтобы сохранить имеющиеся локальные изменения.
- Файлы проекта передаются через SFTP. Развёртывание и проверки выполняются
  на Mac через SSH: `ssh sustovvladimir@192.168.0.102` (порт `22`).
  Команды `scripts/k8s_up.sh`, `scripts/setup_team_tables.sh` и
  `scripts/check_sandbox.sh` запускать из каталога проекта на Mac.
  Абсолютный путь проекта в SSH нужно определить перед запуском: SFTP-путь `/`
  нельзя использовать как рабочий каталог SSH.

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
Пароли не меняются, новых учётных записей БД не создаётся. Старые секреты после сверки
мягко удалены через `vault kv delete`; история сохранялась до перезапуска dev-Vault
при усилении защиты 24.12.2026. После перезапуска восстановлены текущие секреты из `.env`.
Общая политика
больше не разрешает старые пути. Проверка 24.12.2026: оба TO BE DAG-а успешны,
`check_sandbox.sh` — 50 OK / 1 FAIL (оставлен AS IS `pg_bi_mdm` с паролем в метабазе).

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

## Текущая песочница — состояние 24.12.2026

Актуальные команды, структура файлов и ограничения — в [README.md](README.md).
Согласованный формат Secret Engine выше уже реализован; прежние пути
`<команда>/<сервер>/<база>/<учётка>` больше не используются для чтения.

- Airflow **2.8.4**, Python **3.9**, KubernetesExecutor, чарт сообщества
  `airflow-stable/airflow` **8.9.0**, namespace `mdm-airflow`, релиз `airflow`.
  Ранее зафиксированная версия prod — 2.10.3; prod-репозиторий
  `https://git.bi.group/mdm/airflow/airflow` доступен только для чтения.
  Версии кода и зависимостей без отдельного поручения не менять.
- Secrets Backend не настроен. TO BE использует `lib/vault_db` в подах задач,
  Kubernetes auth, общую роль `airflow-worker` и политики `airflow-team` /
  `airflow-team-admin` с `metadata.secret_prefix`. Database Secrets Engine не внедрён.
- Права создавать поды имеет ServiceAccount `airflow`, общий у scheduler и
  webserver. Они входят в доверенную часть системы. У ServiceAccount-ов команд
  и DAG processor прав в Kubernetes нет; processor не монтирует токен SA.
  Scheduler работает с `standalone_dag_processor`. Общая метабаза остаётся
  ограничением изоляции недоверенного кода DAG-ов.
- `task_policy` заменяет `executor_config`, `pod_mutation_hook` сверяет команду,
  ServiceAccount, метку и префикс. Не передавать выбор идентичности автору DAG-а.
- NetworkPolicy разрешает доступ к Vault из всех подов namespace `vault`,
  а из `mdm-airflow` — только с меткой `vault-client=true`.
  Не публиковать Vault через NodePort или порт хоста. `kubectl port-forward`
  держать только на время UI и закрывать перед проверкой изоляции.
- Vault работает в dev-режиме: данные в памяти, аудит в `emptyDir`.
  После пересоздания пода выполнить `./scripts/k8s_up.sh vault`; инициализация
  восстанавливает секреты из `.env`, но не историю KV и не прежний аудит.
- Не давать Airflow root-токен Vault. Значения секретов — только в локальном
  `.env`, Secret-ах кластера и Vault; не в DAG-ах, документах или Git.
- AS IS `pg_bi_mdm` намеренно остаётся в метабазе для сравнения. Отсутствие
  паролей в метабазе относится к TO BE, а не ко всей демонстрационной установке.
- Существующие секреты: `airflow/prod/mdm/mdm-superapp`,
  `airflow/prod/mdm/aioffice-superapp`, `airflow/prod/mdm/mdm-datamart`.
  Последний содержит вымышленный пароль. Новые учётные данные заводить только
  по поручению пользователя; init может перезаписать текущие значения из `.env`.
- Mac M1, 8 ГБ: узел k3d ограничен 4 ГБ, новые поды тоже должны иметь limits.
  Тестовая PostgreSQL — на хосте (`host.docker.internal`).
- Образы импортирует `k8s_up.sh` через `docker save --platform` и `ctr import`.
  Запуск: `./scripts/k8s_up.sh`, при первичной настройке таблиц
  `./scripts/setup_team_tables.sh`, оба TO BE DAG-а, `./scripts/check_sandbox.sh`.
  Перед командами проверять kube-context: не все вспомогательные скрипты его фиксируют.
- Миграция использует CAS=0 и не перезаписывает существующий секрет. Повторный
  запуск с `--delete` после успешного запуска без него не удалит connection:
  повторная запись остановится на CAS. См. порядок проверки в README.

## Документация в базе знаний kb.bi.group

Страница архитектуры: «Airflow + Vault Архитектура».

- Ссылка: https://kb.bi.group/c/K0I8sFxWUb
- ID документа: `e772dc9b-9184-4353-9768-6af43b5ac0de`
- Расположение: BI Innovations → Data office → Data Management / DE Проекты
  команды / Технические сервисы / AIRFLOW (автоматизация сервисов)
  (`library_id` `54416c65-48c5-4b7f-b65d-46608ca381f7`, `space_id` 426,
  `directory_id` 4274).

Страница материалов встречи 15.12.2026: «Airflow + Vault Архитектура. Протокольные встречи. Devops. 15.12.2026».

- Ссылка: https://kb.bi.group/c/FjZQj2abIY
- ID документа: `c1a018d4-e955-4216-aab2-ce4d8c734353`, тот же каталог.
- Раньше на этом месте была инструкция «Airflow + Vault Установка в prod
  (Kubernetes)»; её источник `doc/prod_install.md` остаётся в репозитории и на сайт
  больше не публикуется.

Протокол встречи 21.12.2026: «Airflow + Vault Архитектура. Протокольные встречи. Devops. 21.12.2026».

- Ссылка: https://kb.bi.group/document/view/17f0ae16-70cd-4090-8307-eaf5b2a68d2d
- ID документа: `17f0ae16-70cd-4090-8307-eaf5b2a68d2d`, тот же каталог.
- Содержит протокол и согласованный с DevOps формат Secret Engine; перед правками
  читать актуальное содержимое через MCP.

Страница ИБ: «Airflow + Vault Архитектура. Протокольные встречи. ИБ. 22.12.2026».
ID `34cce05b-a0b3-4d9c-bfa6-44eca5d5cb95`, тот же каталог;
https://kb.bi.group/document/view/34cce05b-a0b3-4d9c-bfa6-44eca5d5cb95.
Результаты сканеров привязаны к дате и охвату, а не означают отсутствие всех рисков.

Относительные ссылки на файлы репозитория при публикации заменяются ссылками на
корпоративный GitLab
(`https://git.bi.group/mdm/arhitecture/-/blob/main/Airflow_vault/...`, папки — `/-/tree/main/...`).
Там лежит копия этого репозитория, поэтому сначала обновить её, потом страницу.

Работа с сайтом:

- Доступ через MCP: `URL` и `TOKEN` из `D:\WORK\kb.bi.group\.env`, токен
  передаётся как `Authorization: Bearer …`. Не выводить токен и не добавлять его
  в документы или в этот репозиторий.
- Публиковать на сайт только по явному поручению пользователя.
- Перед правкой читать актуальную версию (`get_document`,
  `include_content=true`), затем `edit_document` с `mode=preview` и
  `expected_version`, проверить результат, потом `mode=update` с
  `preview_token`. После записи перечитать документ и проверить версию.
- `create_document` не принимает пустое тело: чтобы создать пустую страницу,
  создать её с временным абзацем и очистить через `edit_document`
  (`changes.content = ""`).
- В отчёте давать ссылку и полное расположение документа (библиотека,
  пространство, путь каталогов).

## Протоколы встреч

Ниже сохранена история решений. Текущие пути и ограничения — в разделе
«Текущая песочница» и README; старые результаты не являются новым прогоном тестов.

Протоколы ведутся на странице «Airflow + Vault Архитектура. Протокольные встречи»
(https://kb.bi.group/c/FjZQj2abIY); здесь — их копия.

### Встреча 15.12.2026

Тема: защита учётных данных Airflow с помощью HashiCorp Vault.

Вопросы к проработке:

1. **Разграничение доступа между командами.** Как в одном Airflow разграничить
   доступ к секретам между командами (например, AI_Office и MDM), чтобы DAG одной
   команды не мог получить учётные данные другой? Вариант с отдельной AppRole для
   каждой команды не рассматривать.

   **Ответ:** свой ServiceAccount у подов задач каждой команды, его ставит и проверяет
   политика кластера Airflow (DAG не может подменить его через `pod_override`); в Vault
   одна роль и одна политика на все команды. Показано в демо на KubernetesExecutor.
2. **Модуль vault_db.** Объяснить, как работает модуль `vault_db`: как DAG получает
   подключение к базе данных, где и как модуль берёт пароль в Vault и как пароль
   скрывается в логах.

   **Ответ:** DAG передаёт сервер, базу и учётку; модуль входит в Vault от имени пода
   задачи, читает пароль, собирает подключение в памяти и регистрирует пароль для
   маскирования.
3. **Работы команды DevOps.** Определить, что нужно сделать команде DevOps для
   внедрения решения.

   **Ответ:** инструкция по изменению и добавлению — в конце страницы протоколов
   (раздел 3 в [doc/meeting_2026-12-15.md](doc/meeting_2026-12-15.md)).
4. **Динамические пароли (развитие).** Рассмотреть механизм динамических паролей:
   учётные данные БД создаются в Vault на время задачи с коротким сроком жизни и
   автоматически отзываются.

   **Ответ:** Database Secrets Engine: сначала static roles (Vault сам меняет пароли
   существующих учёток), затем dynamic roles (временная учётка на задачу). Пока
   отложено после реализации подключения Vault.

## Разграничение команд при KubernetesExecutor (сделано 17.12.2026)

**Контекст.** В prod Airflow 2.10.3 работает на **KubernetesExecutor**: каждая задача
выполняется в своём поде, его создаёт scheduler; очередь у всех задач `default`
(проверено 17.12.2026 через REST API prod на DAG-е `etl_occ_sandbox`). Песочница
работает на KubernetesExecutor в k3d.

**Проблема.** При KubernetesExecutor DAG сам задаёт параметры своего пода:

```python
executor_config={"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(
    service_account_name="airflow-worker-mdm"))}
```

Так DAG команды `ai_office` получил бы под с ServiceAccount команды `mdm` и секреты
`mdm`. Под создаёт scheduler от своего имени, поэтому RBAC Kubernetes сам по себе не
помогает. Второй путь — код DAG-файла при разборе: если разбор идёт в scheduler, у
которого есть права на поды, код может создать под с чужим ServiceAccount напрямую.

**Что сделано**

1. [config/airflow_local_settings.py](config/airflow_local_settings.py):
   - `task_policy` заменяет `executor_config` целиком: ServiceAccount
     `airflow-worker-<команда>`, метки `airflow-team` и `vault-client`, `VAULT_KV_PREFIX`.
     У mapped-задач (`.expand()`) у `executor_config` нет сеттера — пишется в
     `partial_kwargs["executor_config"]`;
   - папка DAG-ов — из `[core] dags_folder` (и том, и git-sync); путь не разворачивать
     через `resolve()`: при git-sync это симлинк. DAG-и без папки команды отклоняются;
     `AIRFLOW_ALLOW_DAGS_WITHOUT_TEAM=true` — переходный режим для prod, в песочнице
     не включать;
   - `pod_mutation_hook` (scheduler, после применения `pod_override`): команда DAG-а —
     из метабазы по `dag_id` (`DagModel.fileloc`), ServiceAccount, метка и
     `VAULT_KV_PREFIX` пода должны ей соответствовать, иначе исключение и под не
     создаётся. Подам не от KubernetesExecutor ServiceAccount команд запрещены.
2. Отдельный DAG processor со своим ServiceAccount без прав на поды: код DAG-файлов при
   разборе выполняется там. В чарте 8.9.0 (как в prod) DAG processor-а нет: он добавлен
   Deployment-ом в `extraManifests` (`k8s/airflow/values.yaml`), scheduler DAG-и не
   разбирает (`standalone_dag_processor`). Права на поды — у ServiceAccount `airflow`
   чарта (scheduler и webserver); поды задач команд его не получают.
3. NetworkPolicy в namespace `vault`: к Vault — только поды с `vault-client=true`.
   Vault не публикуется на порт компьютера: проверено, что под через
   `host.docker.internal:8200` иначе обходит NetworkPolicy. То же при работающем
   `kubectl port-forward` (и на `127.0.0.1`, и на IP компьютера) — проверено 17.12.2026,
   поэтому проброс держат только на время работы с UI.
4. Тест [scripts/test_pod_policy.py](scripts/test_pod_policy.py): политика — в DAG
   processor (DagBag), хук — в scheduler (`PodGenerator.construct_pod` с шаблоном пода
   и `with_mutation_hook=True`). Запускается из `scripts/check_sandbox.sh` (пункт 5).
   DAG `ai_office_to_be` проверяет то же вживую (`steal_via_pod_override`,
   `steal_via_pod_override_mapped`).
5. [doc/meeting_2026-12-15.md](doc/meeting_2026-12-15.md) и
   [doc/prod_install.md](doc/prod_install.md) описывают риск, меры и работы DevOps
   для KubernetesExecutor.

**Критерии готовности** — выполнены (`check_sandbox.sh`: 45 из 45).

- `pod_override` с чужим ServiceAccount не даёт DAG-у секретов другой команды
  (политика заменяет его, хук отклоняет под, если политика не сработала).
- Тест политики и хука проходит в `scripts/check_sandbox.sh`.

## Пример текущего подключения

```python
from vault_db import postgres_hook
hook = postgres_hook(server="host.docker.internal", database="vault_test", login="mdm_reader")
```

Для задачи MDM модуль читает `airflow/prod/mdm/mdm-superapp`, проверяет
`host`, `database`, `login`, формирует Connection в памяти и регистрирует пароль
для маскирования. Для другого именованного секрета задаётся `secret_name`,
например `secret_name="datamart"`; демонстрационный datamart не даёт рабочего
подключения к промышленной БД. AS IS `dags/mdm/as_is.py` использует `pg_bi_mdm`
из метабазы и оставлен как явно обозначенное исключение для сравнения.
