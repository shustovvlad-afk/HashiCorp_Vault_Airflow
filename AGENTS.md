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

## Песочница (реализация до изменения путей 24.12.2026)

Описание, запуск и ограничения — в [README.md](README.md).

**Принятое решение (упрощение).** Команды две — `mdm` и `ai_office`. Песочница повторяет
prod (`https://git.bi.group/mdm/airflow/airflow` — репозиторий образа и деплоя prod, **только
чтение**, изменения туда не вносить): Airflow 2.8.4 на Python 3.9 (в prod — 2.10.3), **KubernetesExecutor**,
Helm-чарт сообщества `airflow-stable/airflow` 8.9.0, namespace `mdm-airflow`, релиз
`airflow`; кластер — k3d. Airflow о
Vault не знает: secrets backend не настроен, соединений с паролями в Airflow нет. DAG
знает только сервер, базу и учётку и получает подключение через модуль:

```python
from vault_db import postgres_hook
hook = postgres_hook(server="host.docker.internal", database="vault_test", login="mdm_reader")
```

Пароль модуль берёт из Vault: `airflow/<команда>/<сервер>/<база>/<учётка>` (поля
`password`, необязательные `port` и `conn_type`). Каждая задача — отдельный под; политика
кластера Airflow даёт ему ServiceAccount своей команды (`airflow-worker-<команда>`), и
под входит в Vault по Kubernetes auth. Роль `airflow-worker` и политика `airflow-team`
одни на все команды, команду Vault берёт из сущности `team-<команда>`
(`metadata.team`), к которой привязан ServiceAccount. Отдельной AppRole на команду нет
(условие вопроса 1 встречи 15.12.2026). Пункты 1 («Vault как Secrets Backend») и 3
(«Динамические секреты») из раздела «Что нужно сделать» сознательно заменены этим
подходом; Database Secrets Engine в песочнице не используется.

| Путь | Назначение |
|---|---|
| `scripts/k8s_up.sh`, `scripts/k8s_down.sh` | Кластер k3d `vault-airflow` (1 узел, `--servers-memory 4g`, API кластера на порту 6550), сборка и импорт образа, Vault, Airflow (Helm-чарт `airflow-stable/airflow` 8.9.0, как в prod); остановка и удаление |
| `k8s/vault/` | Vault (dev, namespace `vault`, только `ClusterIP`), ServiceAccount `vault` с `system:auth-delegator`, NetworkPolicy (к Vault — только поды с `vault-client=true`), Job `vault-init` |
| `k8s/airflow/base.yaml`, `k8s/airflow/values.yaml` | Namespace `mdm-airflow`, ServiceAccount-ы команд, тома `./dags` и `./logs` (hostPath узла), метабаза; values чарта 8.9.0: KubernetesExecutor, DAG processor через `extraManifests` (в чарте его нет), лимиты ресурсов |
| `vault/init.sh`, `vault/policies/` | Настройка Vault: аудит, KV v2 `airflow/`, Kubernetes auth и роль `airflow-worker`, сущности `team-<команда>`, userpass `<команда>_admin`, политики `airflow-team`/`airflow-team-admin` (шаблон по `metadata.team`), секреты команд |
| `lib/vault_db/` | Модуль для DAG-ов: `postgres_hook(server, database, login)`. Настройки — env пода задачи (`VAULT_KV_PREFIX`, `VAULT_AUTH_METHOD=kubernetes`, `VAULT_AUTH_ROLE` и др.) |
| `config/airflow_local_settings.py` | Cluster policy: `dags/<team>/` → `access_control`; `task_policy` заменяет `executor_config` целиком (ServiceAccount, метки, `VAULT_KV_PREFIX` команды); `pod_mutation_hook` в scheduler сверяет под с командой DAG-а (`TEAMS`) |
| `docker/airflow/` | Образ Airflow (зависимости — `requirements.txt`, модуль `vault_db`), роли и пользователи `mdm`, `ai_office` (`init.sh`) |
| `dags/mdm/` | TO BE `mdm_to_be` (`to_be.py`: чтение своей таблицы через `vault_db` + проверка изоляции) и AS IS `mdm_as_is` (`as_is.py`) |
| `dags/ai_office/` | `ai_office_to_be`: чтение своей таблицы и попытки достать секрет `mdm`, в том числе через `pod_override` (все должны провалиться) |
| `scripts/check_sandbox.sh`, `scripts/test_pod_policy.py` | Проверка критериев готовности; тест `task_policy` и `pod_mutation_hook` |
| `scripts/airflow_cli.sh` | Разовый под с доступом к метабазе и Vault (для `migrate_connections.py` и тяжёлых команд Airflow CLI) |
| `scripts/migrate_connections.py` | Перенос соединений из метабазы Airflow в Vault по структуре `<team>/<host>/<schema>/<login>` |
| `scripts/setup_team_tables.sh` | База `vault_test`, таблицы `mdm.mdm_data` и `ai_office.ai_office_data`, учётки `mdm_reader` и `ai_office_reader` (только `SELECT` на свою таблицу) |
| `scripts/setup_vault_test_db.sh`, `dags/mdm/as_is.py` | Пример AS IS «как было до Vault»: соединение `pg_bi_mdm` в метабазе Airflow (в песочнице — база `vault_test`) |

Проверка после изменений:

```bash
./scripts/k8s_up.sh                 # кластер, образ, Vault, Airflow (идемпотентно)
./scripts/setup_team_tables.sh
# запустить mdm_to_be и ai_office_to_be (README, шаг 3), затем:
./scripts/check_sandbox.sh
```

Правила для изменений:

- Не давать Airflow root-токен Vault и не класть секреты в манифесты, values,
  DAG-и или метабазу Airflow. Значения — только в `.env` (не коммитится), в Secret-ах
  кластера (их создаёт `k8s_up.sh` из `.env`) и в Vault.
- Не возвращать secrets backend в конфиг Airflow: доступ к Vault есть только у
  модуля `vault_db` в поде задачи команды. ServiceAccount и папку команды задаёт
  политика кластера, а не DAG; права определяет сущность команды в Vault.
- Не заводить роль, политику или AppRole на команду: роль `airflow-worker` и политики
  `airflow-team`/`airflow-team-admin` общие. Новая команда добавляется во все места из
  раздела README «Добавить команду».
- Права создавать поды — только у ServiceAccount `airflow` чарта 8.9.0: он общий у
  scheduler, webserver и шаблона пода (так в prod, отдельный ServiceAccount для webserver
  чарт не поддерживает); поды задач команд его не получают. DAG processor и
  ServiceAccount-ы команд — без прав в Kubernetes, у DAG processor токен не монтируется,
  scheduler DAG-и не разбирает (`AIRFLOW__SCHEDULER__STANDALONE_DAG_PROCESSOR=True`).
- Версии и настройки песочницы сверять с prod (`git.bi.group/mdm/airflow/airflow`:
  `Dockerfile`, `requirements.txt`, `.gitlab-ci.yml`); копия зависимостей prod —
  `docker/airflow/bi_prod_requirements.txt`. Values prod в репозитории нет (CI делает
  `helm upgrade --reuse-values`). Vault не публиковать на порт компьютера (NodePort,
  `-p` k3d): под обойдёт NetworkPolicy через `host.docker.internal`. Тот же обход
  открывает `kubectl port-forward`, даже на `127.0.0.1` (Docker Desktop пропускает
  `host.docker.internal` к портам компьютера), а с `--address <IP>` Vault ещё и виден в
  локальной сети. Проброс для UI Vault — только на время работы с UI; команды Vault —
  через `kubectl -n vault exec`; `check_sandbox.sh` запускать без проброса.
- Ресурсы минимальные (Mac M1, 8 ГБ, рядом работает свой MS SQL): узел k3d с
  лимитом 4 ГБ, у каждого пода `resources.limits`; новые поды — тоже с лимитами.
  Тестовых БД в кластере нет: используется свой PostgreSQL на хосте
  (`host.docker.internal`, так его видят и поды).
- Образы в k3d импортируются через `docker save --platform` + `ctr import`
  (`k3d image import` с хранилищем containerd Docker Desktop тихо ничего не
  импортирует) — это делает `k8s_up.sh`.
- Vault в dev-режиме: после перезапуска пода `vault` выполнить `./scripts/k8s_up.sh vault`.
- В Vault `airflow/` хранятся только эти секреты:
  - `airflow/mdm/<PG_HOST>/vault_test/mdm_reader` — рабочая учётка песочницы,
    её пишет `vault-init`;
  - `airflow/ai_office/<PG_HOST>/vault_test/ai_office_reader` — рабочая учётка второй
    команды (`AI_OFFICE_PG_USER`, `AI_OFFICE_PG_PASSWORD` в `.env`), её пишет `vault-init`;
  - `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner` — пример для
    демонстрации структуры (`password`, `port=5432`, `conn_type=postgres`).
    Пароль в нём придуманный, подключиться к `CLSBINDB02` с ним нельзя. Его пишет
    `vault-init` из `.env` (`DATAMART_PG_HOST`, `DATAMART_PG_PORT`,
    `DATAMART_PG_DB`, `DATAMART_PG_USER`, `DATAMART_PG_PASSWORD`); без
    `DATAMART_PG_PASSWORD` секрет не создаётся.

  Новые креды заводить только по поручению пользователя.

## Документация в базе знаний kb.bi.group

Страница архитектуры: «Airflow + Vault Архитектура».

- Ссылка: https://kb.bi.group/c/K0I8sFxWUb
- ID документа: `e772dc9b-9184-4353-9768-6af43b5ac0de`
- Расположение: BI Innovations → Data office → Data Management / DE Проекты
  команды / Технические сервисы / AIRFLOW (автоматизация сервисов)
  (`library_id` `54416c65-48c5-4b7f-b65d-46608ca381f7`, `space_id` 426,
  `directory_id` 4274).

Страница протоколов встреч: «Airflow + Vault Архитектура. Протокольные встречи».

- Ссылка: https://kb.bi.group/c/FjZQj2abIY
- ID документа: `c1a018d4-e955-4216-aab2-ce4d8c734353`, тот же каталог.
- Раньше на этом месте была инструкция «Airflow + Vault Установка в prod
  (Kubernetes)»; её источник `doc/prod_install.md` остаётся в репозитории и на сайт
  больше не публикуется.

Протокол встречи 21.12.2026: «Airflow + Vault Архитектура. Протокольные встречи. 21.12.2026».

- Ссылка: https://kb.bi.group/document/view/17f0ae16-70cd-4090-8307-eaf5b2a68d2d
- ID документа: `17f0ae16-70cd-4090-8307-eaf5b2a68d2d`, тот же каталог.
- Создана 21.12.2026 как заготовка (тема, участники, вопросы, решения, задачи);
  содержимое встречи пока не заполнено.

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

## Кейс: доступ DAG-а к базе по серверу, базе и учётке (`mdm_reader`)

Самый частый сценарий: у команды есть пользователь БД с постоянным паролем.
DAG знает только сервер, базу и учётку, пароль выдаёт Vault. Соединения в
Airflow нет вообще.

**Что создаётся**

| Где | Что |
|---|---|
| PostgreSQL (`PG_HOST`), база `vault_test` | схема `mdm`, таблица `mdm.mdm_data`, учётка `mdm_reader` (`USAGE` только на `mdm`, `SELECT` только на свою таблицу) |
| Vault | `airflow/mdm/<PG_HOST>/vault_test/mdm_reader`: `password`, `port`, `conn_type=postgres` |
| Airflow | DAG `mdm_to_be` (`dags/mdm/to_be.py`) |
| Метабаза и конфиг Airflow | ничего |

У `PUBLIC` отозваны `CONNECT` к `vault_test` и права на схемы. Пароль лежит только
в `.env` (`MDM_PG_PASSWORD`, его генерирует `scripts/bootstrap_env.sh`) и в Vault.

**Как запустить**

```bash
# 1. База, схема, таблица и учётка (идемпотентно; пароль берётся из .env)
./scripts/setup_team_tables.sh
# 2. Секрет в Vault (Job vault-init)
./scripts/k8s_up.sh vault
# 3. DAG (CLI — в поде DAG processor)
kubectl -n mdm-airflow exec deploy/airflow-dag-processor -c airflow-dag-processor -- airflow dags unpause mdm_to_be
kubectl -n mdm-airflow exec deploy/airflow-dag-processor -c airflow-dag-processor -- airflow dags trigger mdm_to_be
```

**Ожидаемый результат**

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

**Как это работает**

1. Политика кластера даёт поду задачи из `dags/mdm/` ServiceAccount
   `airflow-worker-mdm`, метку `vault-client=true` и `VAULT_KV_PREFIX=mdm`.
2. Задача вызывает `postgres_hook(server, database, login)`. Модуль входит в Vault
   по токену ServiceAccount пода (`/var/run/secrets/kubernetes.io/serviceaccount/token`,
   Kubernetes auth, роль `airflow-worker`), читает
   `airflow/mdm/<server>/<database>/<login>` и отзывает токен. Чтение попадает в
   аудит-лог Vault.
3. Модуль собирает соединение в памяти и отдаёт `PostgresHook(connection=...)`.
   Пароль регистрируется в маскировщике, в логе он выводится как `***`.
4. Изоляция: ServiceAccount `airflow-worker-mdm` привязан к сущности `team-mdm` (`team=mdm`),
   политика `airflow-team` пускает только в `airflow/<team>/*`, то есть в `airflow/mdm/*`;
   учётку без секрета Vault не выдаст; PostgreSQL не пускает `mdm_reader` дальше
   своей таблицы. Вторая команда проверяет это с другой стороны: DAG `ai_office_to_be`.

**Ограничения.** Пароль статический и доступен коду задачи (тот же процесс): если его
вытащат в обход маскирования (например, `password[::-1]`), он будет работать, пока его
не сменят. Поэтому нужна регулярная ротация: смените `MDM_PG_PASSWORD` в `.env` и
повторите шаги 1–2. Следующий шаг — Database Secrets Engine (static/dynamic role).

### Для сравнения: AS IS — как было до Vault

Чтобы показать исходную проблему, заведено соединение **в метабазе Airflow**, как
раньше: Admin → Connections. Оно смотрит в базу `vault_test` под `vault_test_user`
(база и учётка создаются `scripts/setup_vault_test_db.sh`, пароль
`VAULT_TEST_PG_PASSWORD` в `.env`; в Vault этой учётки нет).

В prod соединение `pg_bi_mdm` — это `CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`;
после переноса в Vault DAG вызывает
`postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")`.

| | До Vault | С Vault |
|---|---|---|
| Что знает DAG | `conn_id` `pg_bi_mdm` (в соединении — пароль) | сервер, база, учётка: `postgres_hook("host.docker.internal", "vault_test", "mdm_reader")` |
| Где пароль | таблица `connection` метабазы Airflow | `airflow/mdm/<сервер>/<база>/<учётка>` в Vault |
| DAG | `mdm_as_is` (`dags/mdm/as_is.py`) | `mdm_to_be` (`dags/mdm/to_be.py`) |
| Кто видит пароль | все, у кого есть доступ к Connections в UI, `airflow connections get` или к метабазе; код DAG-а **любой** команды | только код задачи команды mdm (ServiceAccount `airflow-worker-mdm`, сущность `team-mdm`) и администратор секретов `mdm_admin` |
| Аудит чтения | нет | аудит-лог Vault |

Соединение в метабазе создаётся вручную (README, «AS IS: `mdm_as_is`»), его нет в скриптах запуска. Удалить его:

```bash
./scripts/airflow_cli.sh -- airflow connections delete pg_bi_mdm
```

**Пока это соединение существует, критерий «в таблице `connection` нет паролей»
не выполняется, и `scripts/check_sandbox.sh` падает на первом пункте.** В песочнице
пустой `AIRFLOW_FERNET_KEY`, поэтому пароль лежит в метабазе даже без
шифрования (`is_encrypted = false`). Это тоже часть того, «как было».
