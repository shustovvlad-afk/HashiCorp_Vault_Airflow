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
| `docker-compose.yml` | Vault (dev), Airflow 2.10 (CeleryExecutor), воркеры `team_opera`/`team_mdm`, тестовые БД (профиль `local-db`) |
| `vault/init.sh`, `vault/policies/`, `vault/sql/` | Настройка Vault: аудит, KV v2 `airflow/`, AppRole, userpass, политики, Database Secrets Engine |
| `lib/vault_team_backend/` | Secrets backend: `VaultBackend` + AppRole из файлов + поле `vault_dynamic_role` |
| `config/airflow_local_settings.py` | Cluster policy: `dags/<team>/` → очередь `<team>` и `access_control` |
| `docker/airflow/` | Образ Airflow (зависимости — `requirements.txt`), инициализация ролей и пользователей |
| `dags/team_opera/`, `dags/team_mdm/` | Демо-DAG-и, в т. ч. `team_opera_cross_team_attempt` (проверка изоляции) |
| `scripts/check_sandbox.sh` | Проверка критериев готовности |
| `scripts/migrate_connections.py` | Перенос соединений из метабазы Airflow в Vault |
| `scripts/setup_vault_test_db.sh`, `dags/team_opera/pg_vault_test.py` | Кейс «обычное соединение со статическим пользователем» (см. ниже) |
| `scripts/setup_bi_mdm_db.sh` | Соединение `pg_bi_mdm` (`airflow/team_opera/connections/pg_bi_mdm`): локальная копия прод-коннекта CLSBINDB02 / `bi_mdm_prod_01` / `svc_airflow_app`, пароль `BI_MDM_PG_PASSWORD` в `.env` |
| `scripts/setup_team_tables.sh`, `dags/<team>/pg_own_table.py` | Таблицы команд в базе `bi_teams`: `opera.opera_data` (учётка `opera_reader`, соединение `pg_opera`) и `mdm.mdm_data` (`mdm_reader`, `pg_mdm`). Каждая учётка читает только свою таблицу; соединения только в Vault своей команды |
| `dags/team_opera/pg_before_vault.py` | Антипример «как было до Vault»: то же соединение в метабазе Airflow |

Проверка после изменений:

```bash
docker compose --profile local-db up -d --build
# запустить демо-DAG-и (README, шаг 3), затем:
./scripts/check_sandbox.sh
```

Правила для изменений:

- Не давать Airflow root-токен Vault и не класть секреты в `docker-compose.yml`,
  DAG-и или метабазу Airflow. Значения — только в `.env` (не коммитится) и в Vault.
- Новая команда добавляется во все места из раздела README «Добавить новую команду».

## Документация в базе знаний kb.bi.group

Страница архитектуры: «Airflow + Vault Архитектура».

- Ссылка: https://kb.bi.group/c/K0I8sFxWUb
- ID документа: `e772dc9b-9184-4353-9768-6af43b5ac0de`
- Расположение: BI Innovations → Data office → Data Management / DE Проекты
  команды / Технические сервисы / AIRFLOW (автоматизация сервисов)
  (`library_id` `54416c65-48c5-4b7f-b65d-46608ca381f7`, `space_id` 426,
  `directory_id` 4274).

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

## Кейс: обычное соединение со статическим пользователем БД (`vault_test`)

Самый частый сценарий: у команды есть отдельный пользователь БД с постоянным
паролем, и DAG читает данные через обычное соединение Airflow. Кейс показывает,
что такое соединение тоже хранится только в Vault, а DAG пишется как обычно.

**Что создаётся**

| Где | Что |
|---|---|
| PostgreSQL (`PG_HOST` из `.env`) | база `vault_test`, таблица `test(id serial, value text)` с одной строкой; пользователь `VAULT_TEST_PG_USER` (по умолчанию `vault_test_user`) с правами `CONNECT` на базу и `SELECT` на `test`. У `PUBLIC` право `CONNECT` к базе отозвано |
| Vault | `airflow/team_opera/connections/pg_vault_test`: `conn_type=postgres`, `host`, `port`, `schema=vault_test`, `login`, `password` |
| Airflow | DAG `team_opera_pg_vault_test` (`dags/team_opera/pg_vault_test.py`), задача `read_test_value` |
| Метабаза Airflow | ничего: в таблице `connection` записи `pg_vault_test` нет |

Пароль пользователя лежит только в `.env` (`VAULT_TEST_PG_PASSWORD`, его
генерирует `scripts/bootstrap_env.sh`) и в Vault. В DAG-е, `docker-compose.yml`
и метабазе его нет.

**Как запустить**

```bash
# 1. База, таблица, строка и пользователь (идемпотентно; пароль берётся из .env)
./scripts/setup_vault_test_db.sh
# 2. Соединение pg_vault_test в Vault (vault/init.sh пишет его, если задан VAULT_TEST_PG_PASSWORD)
docker compose --profile local-db run --rm --no-deps vault-init
# 3. DAG
docker compose exec airflow-scheduler airflow dags unpause team_opera_pg_vault_test
docker compose exec airflow-scheduler airflow dags trigger team_opera_pg_vault_test
```

**Ожидаемый результат** в логе задачи `read_test_value`:

```
Соединение: postgres://vault_test_user@host.docker.internal:5432/vault_test
password: ***
Значение из vault_test.test: Hello from vault_test! Это строка из PostgreSQL.
```

**Как это работает**

1. Политика кластера отправляет задачу из `dags/team_opera/` в очередь `team_opera`.
2. Воркер team_opera входит в Vault по своей AppRole и вызывает
   `BaseHook.get_connection("pg_vault_test")`. Secrets backend читает
   `airflow/team_opera/connections/pg_vault_test`, и это чтение попадает в аудит-лог Vault.
3. `PostgresHook` подключается под `vault_test_user` и выполняет
   `SELECT value FROM test`.
4. Пароль соединения Airflow регистрирует как секрет, поэтому в логе он выводится как `***`.

**Ограничения.** Пароль статический: если его вытащат в обход маскирования
(например, `password[::-1]`), он будет работать, пока его не сменят. Поэтому для
статических пользователей нужна регулярная ротация: смените
`VAULT_TEST_PG_PASSWORD` в `.env` и повторите шаги 1–2. В идеале переведите
пользователя на Database Secrets Engine: на static role (Vault сам меняет
пароль) или на динамическую роль, как у `pg_team_opera`. Команда team_mdm соединение
`pg_vault_test` не видит, потому что её политика Vault не пускает в `airflow/team_opera/*`.

### Для сравнения: как было до Vault (антипример)

Чтобы показать исходную проблему, то же подключение заведено вторым соединением
**в метабазе Airflow**, как раньше: Admin → Connections.

| | До Vault | С Vault |
|---|---|---|
| Соединение | `pg_vault_test_metastore` | `pg_vault_test` |
| Где хранится | таблица `connection` метабазы Airflow | `airflow/team_opera/connections/pg_vault_test` в Vault |
| DAG | `team_opera_pg_before_vault` (`dags/team_opera/pg_before_vault.py`) | `team_opera_pg_vault_test` (`dags/team_opera/pg_vault_test.py`) |
| Кто видит пароль | все, у кого есть доступ к Connections в UI, `airflow connections get` или к метабазе; код DAG-а **любой** команды | только воркер team_opera (политика Vault) и администратор секретов team_opera |
| Аудит чтения | нет | аудит-лог Vault |
| Результат DAG-а | `Hello from vault_test! ...` | `Hello from vault_test! ...` |

Код обоих DAG-ов одинаковый, отличается только `conn_id`. Airflow ищет
соединение по порядку: secrets backend (Vault) → переменные окружения →
метабаза. Поэтому DAG «до Vault» тоже работает на воркере team_opera.

Соединение в метабазе создаётся вручную, его нет в `init`-скриптах. Удалить его:

```bash
docker compose exec airflow-scheduler airflow connections delete pg_vault_test_metastore
```

**Пока это соединение существует, критерий «в таблице `connection` нет паролей»
не выполняется, и `scripts/check_sandbox.sh` падает на первом пункте.** В песочнице
пустой `AIRFLOW_FERNET_KEY`, поэтому пароль лежит в метабазе даже без
шифрования (`is_encrypted = false`). Это тоже часть того, «как было».
