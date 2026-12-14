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

## Песочница (реализация)

Описание, запуск и ограничения — в [README.md](README.md).

| Путь | Назначение |
|---|---|
| `docker-compose.vault.yml` | Стек Vault (проект `sandbox-vault`): `vault` (dev) и `vault-init`; создаёт сеть `vault-airflow` и тома `vault-approle-<team>` |
| `docker-compose.airflow.yml` | Стек Airflow 2.10 (проект `sandbox-airflow`, CeleryExecutor): метабаза, Redis, webserver, scheduler, воркеры `team_opera`/`team_mdm`, `airflow-cli` (профиль `tools`). Сеть и тома Vault — `external` |
| `vault/init.sh`, `vault/policies/`, `vault/sql/` | Настройка Vault: аудит, KV v2 `airflow/`, AppRole, userpass, политики, Database Secrets Engine |
| `lib/vault_team_backend/` | Secrets backend: `VaultBackend` + AppRole из файлов + поле `vault_dynamic_role` |
| `config/airflow_local_settings.py` | Cluster policy: `dags/<team>/` → очередь `<team>` и `access_control` |
| `docker/airflow/` | Образ Airflow (зависимости — `requirements.txt`), инициализация ролей и пользователей |
| `dags/team_opera/`, `dags/team_mdm/` | Демо-DAG-и, в т. ч. `team_opera_cross_team_attempt` (проверка изоляции) |
| `scripts/check_sandbox.sh` | Проверка критериев готовности |
| `scripts/migrate_connections.py` | Перенос соединений из метабазы Airflow в Vault |
| `scripts/setup_team_tables.sh`, `dags/<team>/pg_own_table.py` | Таблицы команд в базе `bi_teams`: `opera.opera_data` (учётка `opera_reader`, соединение `pg_opera`) и `mdm.mdm_data` (`mdm_reader`, `pg_mdm`). Каждая учётка читает только свою таблицу. Это **единственные** креды в Vault `airflow/` (см. ниже) |
| `scripts/setup_vault_test_db.sh`, `dags/team_opera/pg_before_vault.py` | Антипример «как было до Vault»: соединение `pg_vault_test_metastore` в метабазе Airflow |

Проверка после изменений:

```bash
docker compose -f docker-compose.vault.yml up -d            # сначала Vault
docker compose -f docker-compose.airflow.yml up -d --build
# запустить демо-DAG-и (README, шаг 3), затем:
./scripts/check_sandbox.sh
```

Правила для изменений:

- Не давать Airflow root-токен Vault и не класть секреты в compose-файлы,
  DAG-и или метабазу Airflow. Значения — только в `.env` (не коммитится) и в Vault.
- Новая команда добавляется во все места из раздела README «Добавить новую команду».
- Vault и Airflow — отдельные compose-стеки; не сводить их обратно в один файл.
  В сети `vault-airflow` из стека Airflow только воркеры команд (и `airflow-cli`).
- Ресурсы минимальные (Mac, 8 ГБ, рядом работает свой MS SQL): у каждого сервиса
  `deploy.resources.limits`; новые сервисы — тоже с лимитами. Тестовых БД в
  контейнерах нет: используются свои PostgreSQL/MS SQL на хосте (`host.docker.internal`).
- Контейнер `vault` в dev-режиме: после его пересоздания выполнить
  `docker compose -f docker-compose.vault.yml up -d --force-recreate vault-init`.
- В Vault `airflow/` хранятся только соединения `pg_opera` (team_opera) и `pg_mdm`
  (team_mdm), оба с логином и паролем. Новые креды заводить только по поручению
  пользователя.

## Документация в базе знаний kb.bi.group

Страница архитектуры: «Airflow + Vault Архитектура».

- Ссылка: https://kb.bi.group/c/K0I8sFxWUb
- ID документа: `e772dc9b-9184-4353-9768-6af43b5ac0de`
- Расположение: BI Innovations → Data office → Data Management / DE Проекты
  команды / Технические сервисы / AIRFLOW (автоматизация сервисов)
  (`library_id` `54416c65-48c5-4b7f-b65d-46608ca381f7`, `space_id` 426,
  `directory_id` 4274).

Страница инструкции: «Airflow + Vault Установка в prod (Kubernetes)», источник —
`doc/prod_install.md`.

- Ссылка: https://kb.bi.group/document/view/c1a018d4-e955-4216-aab2-ce4d8c734353
- ID документа: `c1a018d4-e955-4216-aab2-ce4d8c734353`, тот же каталог.
- Относительные ссылки на файлы репозитория при публикации заменяются ссылками на
  GitHub (`https://github.com/shustovvlad-afk/HashiCorp_Vault_Airflow/blob/main/...`).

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

## Кейс: соединения команд со статическими пользователями БД (`pg_opera`, `pg_mdm`)

Самый частый сценарий: у команды есть отдельный пользователь БД с постоянным
паролем, и DAG читает данные через обычное соединение Airflow. Соединение
хранится только в Vault, а DAG пишется как обычно. В Vault `airflow/` других
кредов нет.

**Что создаётся**

| Где | team_opera | team_mdm |
|---|---|---|
| PostgreSQL (`PG_HOST`), база `bi_teams` | схема `opera`, таблица `opera.opera_data`, учётка `opera_reader` (`USAGE` только на `opera`, `SELECT` только на свою таблицу) | схема `mdm`, таблица `mdm.mdm_data`, учётка `mdm_reader` (то же для `mdm`) |
| Vault | `airflow/team_opera/connections/pg_opera`: `conn_type`, `host`, `port`, `schema=bi_teams`, `login`, `password`, `description` | `airflow/team_mdm/connections/pg_mdm`: то же |
| Airflow | DAG `team_opera_pg_own_table` | DAG `team_mdm_pg_own_table` |
| Метабаза Airflow | ничего | ничего |

У `PUBLIC` отозваны `CONNECT` к `bi_teams` и права на схемы. Пароли лежат только
в `.env` (`OPERA_PG_PASSWORD`, `MDM_PG_PASSWORD`, их генерирует
`scripts/bootstrap_env.sh`) и в Vault.

**Как запустить**

```bash
# 1. База, схемы, таблицы и учётки (идемпотентно; пароли берутся из .env)
./scripts/setup_team_tables.sh
# 2. Соединения pg_opera и pg_mdm в Vault
docker compose -f docker-compose.vault.yml up -d --force-recreate vault-init
# 3. DAG-и
for d in team_opera_pg_own_table team_mdm_pg_own_table; do
  docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags unpause $d
  docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger $d
done
```

**Ожидаемый результат** (team_opera; у team_mdm симметрично):

```
read_own_table:
  Соединение: postgres://opera_reader@host.docker.internal:5432/bi_teams
  password: ***
  Значение из opera.opera_data: Данные команды Опера (opera.opera_data)
check_isolation:
  OK: mdm.mdm_data недоступна: ERROR:  permission denied for schema mdm
  OK: соединение pg_mdm недоступно
```

**Как это работает**

1. Политика кластера отправляет задачу из `dags/team_opera/` в очередь `team_opera`.
2. Воркер team_opera входит в Vault по своей AppRole и вызывает
   `BaseHook.get_connection("pg_opera")`. Secrets backend читает
   `airflow/team_opera/connections/pg_opera`, и это чтение попадает в аудит-лог Vault.
3. `PostgresHook` подключается под `opera_reader` и читает `opera.opera_data`.
4. Пароль соединения Airflow регистрирует как секрет, поэтому в логе он выводится как `***`.
5. Изоляция двойная: Vault не отдаёт воркеру team_opera `pg_mdm` (политика не пускает
   в `airflow/team_mdm/*`), а PostgreSQL не пускает `opera_reader` в схему `mdm`.

**Ограничения.** Пароли статические: если пароль вытащат в обход маскирования
(например, `password[::-1]`), он будет работать, пока его не сменят. Поэтому нужна
регулярная ротация: смените пароль в `.env` и повторите шаги 1–2. В идеале переведите
учётки на Database Secrets Engine: на static role (Vault сам меняет пароль) или на
динамическую роль (`team_opera_pg` / `team_mdm_mssql` уже настроены в Vault).

### Для сравнения: как было до Vault (антипример)

Чтобы показать исходную проблему, заведено соединение **в метабазе Airflow**, как
раньше: Admin → Connections. Оно смотрит в базу `vault_test` под `vault_test_user`
(база и учётка создаются `scripts/setup_vault_test_db.sh`, пароль
`VAULT_TEST_PG_PASSWORD` в `.env`; в Vault этой учётки нет).

| | До Vault | С Vault |
|---|---|---|
| Соединение | `pg_vault_test_metastore` | `pg_opera` / `pg_mdm` |
| Где хранится | таблица `connection` метабазы Airflow | `airflow/<team>/connections/<conn_id>` в Vault |
| DAG | `team_opera_pg_before_vault` (`dags/team_opera/pg_before_vault.py`) | `team_opera_pg_own_table` / `team_mdm_pg_own_table` |
| Кто видит пароль | все, у кого есть доступ к Connections в UI, `airflow connections get` или к метабазе; код DAG-а **любой** команды | только воркер своей команды (политика Vault) и администратор секретов команды |
| Аудит чтения | нет | аудит-лог Vault |

DAG-и пишутся одинаково, отличается только `conn_id`. Airflow ищет
соединение по порядку: secrets backend (Vault) → переменные окружения →
метабаза. Поэтому DAG «до Vault» тоже работает на воркере team_opera.

Соединение в метабазе создаётся вручную, его нет в `init`-скриптах. Удалить его:

```bash
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow connections delete pg_vault_test_metastore
```

**Пока это соединение существует, критерий «в таблице `connection` нет паролей»
не выполняется, и `scripts/check_sandbox.sh` падает на первом пункте.** В песочнице
пустой `AIRFLOW_FERNET_KEY`, поэтому пароль лежит в метабазе даже без
шифрования (`is_encrypted = false`). Это тоже часть того, «как было».
