# Airflow + HashiCorp Vault: песочница

Песочница к задаче из [AGENTS.md](AGENTS.md): пароли из соединений Airflow
переезжают в Vault, каждая команда видит только свои секреты, а пароли к базам
данных выдаются временно.

## Что это решает

| Угроза | Что сделано в песочнице |
|---|---|
| Пароль лежит в метабазе Airflow, его видно в UI и через `airflow connections get` | Соединения хранятся в Vault (KV v2). В таблице `connection` паролей нет |
| `print(conn.password)` в DAG-е | В логе выводится `***` (маскирование Airflow) |
| Пароль всё-таки вытащили в обход маскирования (`password[::-1]`, base64 и т. п.) | Пароли к БД **временные**: Vault создаёт отдельную учётку на 5 минут (максимум 15) и затем удаляет её из базы. Украденный пароль быстро перестаёт работать |
| DAG команды A читает секреты команды B | У каждой команды свой воркер, своя AppRole и своя политика Vault. Политика кластера Airflow не даёт отправить задачу в чужую очередь. Попытка чтения чужого секрета заканчивается ответом 403 |
| Утекли `role_id`/`secret_id` воркера | Вход и токен привязаны к IP воркера (`*_bound_cidrs`). С другого адреса Vault их не примет |
| Непонятно, кто и когда читал секрет | В Vault включён аудит: каждое обращение пишется в журнал |
| Все сидят в Airflow админами | Пользователи команд получают роли `team_opera`/`team_mdm`: только свои DAG-и, без доступа к Connections, Variables и чужим DAG-ам |

### Схема

```
                 ┌────────────── Vault ───────────────┐
                 │ KV airflow/team_opera/…/pg_opera   │
                 │    airflow/team_mdm/…/pg_mdm       │
                 │ database/creds/team_opera_pg  ─────┼──► ваш PostgreSQL
                 │ database/creds/team_mdm_mssql ─────┼──► ваш MS SQL
                 │ AppRole team_opera / team_mdm      │
                 │ audit.log                          │
                 └──────▲──────────────────▲──────────┘
  AppRole team_opera    │                  │  AppRole team_mdm
     (IP 172.30.0.101)  │                  │  (IP 172.30.0.102)
┌───────────────────────┴──┐   ┌───────────┴──────────────┐
│ worker-team-opera        │   │ worker-team-mdm          │
│ очередь team_opera       │   │ очередь team_mdm         │
│ соединение pg_opera      │   │ соединение pg_mdm        │
└──▲──────────┬────────────┘   └─────────────┬──────────▲─┘
   │          │ SQL                          │ SQL      │
   │ ┌────────▼───────── PostgreSQL ─────────▼────────┐ │
   │ │ испытуемые таблицы, база bi_teams:             │ │
   │ │ opera.opera_data ◄─ только opera_reader        │ │
   │ │ mdm.mdm_data     ◄─ только mdm_reader          │ │
   │ │ чужая схема → permission denied                │ │
   │ └────────────────────────────────────────────────┘ │
   │           Redis (Celery)                           │
┌──┴────────────────────────────────────────────────────┴──┐
│ scheduler: DAG из dags/team_opera/ → очередь team_opera, │
│            DAG из dags/team_mdm/   → очередь team_mdm    │
│ webserver: без доступа к Vault                           │
└──────────────────────────────────────────────────────────┘
```

## Что внутри

| Путь | Назначение |
|---|---|
| `docker-compose.vault.yml` | Стек Vault: `vault` (dev) и `vault-init`. Создаёт сеть `vault-airflow` и тома `vault-approle-<team>` |
| `docker-compose.airflow.yml` | Стек Airflow (CeleryExecutor): метабаза, Redis, webserver, scheduler, воркеры команд, служебный `airflow-cli` |
| `vault/init.sh` | Настройка Vault: аудит, KV, AppRole, политики, Database Secrets Engine, демо-секреты |
| `vault/policies/*.hcl` | Политики: `team_x` для воркеров, `team_x-admin` для людей |
| `vault/sql/*.sql` | SQL, которым Vault создаёт временные учётки в PostgreSQL и MS SQL |
| `lib/vault_team_backend/` | Secrets backend: штатный `VaultBackend` + AppRole из файлов + динамические учётки БД |
| `config/airflow_local_settings.py` | Политика кластера: папка DAG-а определяет очередь и права в UI |
| `docker/airflow/` | Образ Airflow (+ провайдер MS SQL) и инициализация ролей и пользователей |
| `dags/team_opera/`, `dags/team_mdm/` | Демо-DAG-и |
| `scripts/check_sandbox.sh` | Проверка критериев готовности |
| `scripts/migrate_connections.py` | Перенос существующих соединений из Airflow в Vault |

## Быстрый старт

Нужны Docker с Compose v2 (2.20+) и примерно 3 ГБ свободной памяти для Docker.

Vault и Airflow — **два отдельных compose-стека**, их можно запускать, обновлять и
останавливать независимо:

| Стек | Файл | Проект | Сервисы |
|---|---|---|---|
| Vault | `docker-compose.vault.yml` | `sandbox-vault` | `vault`, `vault-init` |
| Airflow | `docker-compose.airflow.yml` | `sandbox-airflow` | `airflow-db`, `redis`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `airflow-worker-team-opera`, `airflow-worker-team-mdm`, `airflow-cli` (профиль `tools`) |

Связь стеков — только через то, что создаёт стек Vault:

- **сеть `vault-airflow`**. В ней Vault и воркеры команд с фиксированными IP
  (к ним привязаны AppRole). Webserver, scheduler, метабаза и Redis сидят во
  внутренней сети стека Airflow и Vault не видят;
- **тома `vault-approle-team_opera` / `vault-approle-team_mdm`** с `role_id` и
  `secret_id` воркеров. Их заполняет `vault-init`.

Поэтому стек Vault запускается первым.

Лимиты ресурсов (`deploy.resources.limits`) подобраны под ноутбук с 8 ГБ:

| Сервис | CPU | Память | Обычно занято |
|---|---|---|---|
| `vault` | 0.5 | 384 МБ | ~190 МБ |
| `vault-init` (разовый) | 0.5 | 256 МБ | — |
| `airflow-db` | 0.5 | 256 МБ | ~95 МБ |
| `redis` | 0.25 | 64 МБ | ~11 МБ |
| `airflow-init` (разовый) | 1 | 768 МБ | — |
| `airflow-webserver` (1 процесс gunicorn) | 1 | 1 ГБ | ~700 МБ |
| `airflow-scheduler` (1 парсер DAG-ов) | 1 | 768 МБ | ~270 МБ |
| `airflow-worker-team-*` (по 1 задаче) | 1 | 768 МБ | ~360 МБ |

Всего в работе около 2,3 ГБ. Больше параллельности: `AIRFLOW_WORKER_CONCURRENCY` и
`AIRFLOW_WEBSERVER_WORKERS` в `.env` (тогда поднимите и лимиты памяти).

### 1. Настройка `.env`

```bash
./scripts/bootstrap_env.sh
```

Скрипт создаст `.env` со случайными ключами. Затем откройте `.env` и укажите
свои базы данных.

**Ваши PostgreSQL и MS SQL** (они у вас уже установлены):

- `PG_HOST` / `MSSQL_HOST`: по умолчанию `host.docker.internal`, то есть машина,
  на которой запущен Docker. Если базы работают в своих Docker-контейнерах,
  укажите IP этих контейнеров или подключите контейнеры к сети песочницы.
- `PG_ADMIN_USER` / `PG_ADMIN_PASSWORD`: пользователь с правом `CREATEROLE`.
  Им Vault создаёт и удаляет временные учётки.
- `MSSQL_ADMIN_USER` / `MSSQL_ADMIN_PASSWORD`: логин с правами создавать логины
  и пользователей (`securityadmin` + `db_owner` в `MSSQL_DB`, проще всего `sa`).
- Базы должны принимать подключения из Docker-сети. Для PostgreSQL:
  `listen_addresses = '*'` и строка в `pg_hba.conf` для подсети Docker
  (например, `host all all 172.16.0.0/12 scram-sha-256`).

> Временные учётки получают только чтение: `SELECT` в схеме `public`
> (PostgreSQL) и `db_datareader` (MS SQL). Права меняются в `vault/sql/*.sql`.

### 2. Запуск

```bash
# 1) Vault: сеть vault-airflow, тома AppRole, настройка Vault (vault-init)
docker compose -f docker-compose.vault.yml up -d
# 2) Airflow
docker compose -f docker-compose.airflow.yml up -d --build
```

Проверьте, что Vault подключился к базам:

```bash
docker compose -f docker-compose.vault.yml logs vault-init
```

Должны быть строки `динамическая роль team_opera_pg` и `динамическая роль team_mdm_mssql`.
Если вместо них `ВНИМАНИЕ: не удалось подключиться`, проверьте `PG_*`/`MSSQL_*`
и доступность баз из Docker, затем перезапустите настройку:

```bash
docker compose -f docker-compose.vault.yml up -d --force-recreate vault-init
```

> Vault работает в dev-режиме и хранит данные в памяти. После **любого**
> перезапуска контейнера `vault` (рестарт Docker, смена его настроек) Vault пустой:
> выполните ту же команду. Она заново настроит Vault и выдаст воркерам новые
> `secret_id`; стек Airflow перезапускать не нужно.

### 3. Демо-DAG-и

Откройте Airflow: http://localhost:8080. Логины:

| Логин | Пароль | Что видит |
|---|---|---|
| `admin` | `AIRFLOW_ADMIN_PASSWORD` из `.env` | всё |
| `team_opera` | `AIRFLOW_TEAM_PASSWORD` | только DAG-и `team_opera_*` |
| `team_mdm` | `AIRFLOW_TEAM_PASSWORD` | только DAG-и `team_mdm_*` |

В Vault у каждой команды одно соединение с логином и паролем к своей таблице:
`airflow/team_opera/connections/pg_opera` и `airflow/team_mdm/connections/pg_mdm`.
Учётки и таблицы в PostgreSQL создаёт скрипт (пароли берутся из `.env`):

```bash
./scripts/setup_team_tables.sh
```

DAG-и появляются в списке примерно через минуту после запуска. Включите и
запустите их в UI или из консоли:

```bash
for d in team_opera_pg_own_table team_mdm_pg_own_table team_opera_cross_team_attempt; do
  docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags unpause $d
  docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger $d
done
```

Что будет в логах задач:

- `team_opera_pg_own_table` / `team_mdm_pg_own_table`, задача `read_own_table`:
  `Соединение: postgres://opera_reader@…/bi_teams`, `password: ***` и строка из
  своей таблицы (`opera.opera_data` / `mdm.mdm_data`).
- Там же задача `check_isolation` **успешна**, если чужая таблица отвечает
  `permission denied for schema …`, а соединение чужой команды не найдено.
- `team_opera_cross_team_attempt`: задача пытается прочитать секреты team_mdm и уйти
  в очередь `team_mdm`. Она **успешна**, если доступа нет:
  `OK: соединение pg_mdm недоступно`, `OK: Vault ответил 403 Forbidden`.

### 4. Проверка критериев готовности

```bash
./scripts/check_sandbox.sh
```

```
1. В метабазе Airflow нет паролей соединений
  [OK]   соединений с паролями: 0
2. Воркер team_opera видит свои секреты и не видит секреты team_mdm
  [OK]   свой секрет читается
  [OK]   KV team_mdm: 403 Forbidden
  [OK]   учётки БД team_mdm: 403 Forbidden
3. Украденные role_id/secret_id не работают с другого адреса
  [OK]   вход по AppRole team_opera с чужого IP отклонён
4. Динамические учётки БД с коротким TTL
  [OK]   PostgreSQL team_opera: TTL 300s
5. Пароли в логах задач замаскированы
  [OK]   в логах password: *** и нет значений паролей
6. Обращения к секретам пишутся в аудит Vault
  [OK]   записей об чтении секретов команд: 38
7. Учётки команд в PostgreSQL читают только свою таблицу (bi_teams)
  [OK]   team_opera (pg_opera): читает opera.opera_data, к mdm.mdm_data нет доступа
  [OK]   team_mdm (pg_mdm): читает mdm.mdm_data, к opera.opera_data нет доступа
```

Аудит-лог Vault:

```bash
docker compose -f docker-compose.vault.yml exec vault tail -f /vault/logs/audit.log
```

### Остановка

Сначала Airflow (он использует сеть и тома стека Vault), потом Vault:

```bash
docker compose -f docker-compose.airflow.yml down -v
docker compose -f docker-compose.vault.yml down -v
```

Vault в dev-режиме хранит данные в памяти, поэтому при следующем `up` всё
настраивается заново.

## Как с этим работать

### Добавить секрет команде

Администратор секретов команды входит в Vault (UI: http://localhost:8200,
метод **Username**, пользователи `team_opera_admin` / `team_mdm_admin`, пароль
`VAULT_TEAM_ADMIN_PASSWORD`) и создаёт секрет в своей папке.
Чужие папки ему недоступны.

Обычное соединение (`conn_id` = имя секрета):

```bash
vault kv put airflow/team_opera/connections/my_api \
  conn_type=http host=api.example.com login=svc password='...'
```

Соединение с временной учёткой БД. Логина и пароля в секрете нет, вместо них
указывается роль Database Secrets Engine:

```bash
vault kv put airflow/team_opera/connections/my_pg \
  conn_type=postgres host=db.example.com port=5432 schema=sales \
  vault_dynamic_role=team_opera_pg
```

Переменная (`Variable.get("my_token")`):

```bash
vault kv put airflow/team_opera/variables/my_token value='...'
```

В DAG-ах ничего менять не нужно: `BaseHook.get_connection("my_pg")`,
`PostgresHook(postgres_conn_id="my_pg")` и `Variable.get(...)` работают как
раньше.

### Перенести существующие соединения из Airflow

```bash
T=$(docker compose -f docker-compose.vault.yml exec -T -e VAULT_ADDR=http://127.0.0.1:8200 vault \
      vault login -field=token -method=userpass username=team_opera_admin)
```

```bash
docker compose -f docker-compose.airflow.yml run --rm -e VAULT_TOKEN="$T" \
  airflow-cli python /scripts/migrate_connections.py \
  --team team_opera --conn-id my_pg --conn-id my_api \
  --dynamic-role my_pg=team_opera_pg --delete
```

`airflow-cli` — служебный контейнер стека Airflow (профиль `tools`): он видит
и метабазу, и Vault, но своей AppRole у него нет, токен передаётся явно.
Без `--delete` соединения только копируются, а `--dry-run` показывает, что
будет записано. С `--dynamic-role` логин и пароль в Vault не переносятся.

### Добавить новую команду (`team_c`)

1. `vault/policies/team_c.hcl` и `team_c-admin.hcl`: по образцу `team_opera`.
2. `vault/init.sh`: `setup_approle team_c "$TEAM_C_WORKER_IP"`,
   пользователь `team_c_admin`, роль БД (если нужна).
3. `docker-compose.vault.yml`: том `approle-team-c` (`name: vault-approle-team_c`),
   смонтировать его в `vault-init` как `/out/team_c`, передать `TEAM_C_WORKER_IP`.
4. `docker-compose.airflow.yml`: тот же том как `external: true` и сервис
   `airflow-worker-team-c` по образцу `airflow-worker-team-opera` (очередь
   `team_c`, свой IP в сети `vault-airflow` вне `SANDBOX_IP_RANGE`,
   `connections_path: team_c/connections`, лимиты ресурсов).
5. `config/airflow_local_settings.py`: добавить `team_c` в `TEAMS`.
6. `docker/airflow/init.sh`: роль и пользователь `team_c`.
7. Папка `dags/team_c/`.

## Ограничения и переход на промышленный сервер

Песочница показывает механику. Для промышленного сервера нужно:

- **Vault не в dev-режиме**: хранилище Raft или Consul, TLS, auto-unseal
  (KMS/HSM), отзыв root-токена после настройки. Сейчас Vault доступен по HTTP.
- **Доставка secret_id**: в песочнице он лежит в файле без срока действия.
  В промышленной среде лучше Vault Agent (auto-auth + response wrapping) или
  Kubernetes auth, а у secret_id должен быть TTL и ротация.
- **Пароль администратора БД у Vault**: после настройки выполните
  `vault write -f database/rotate-root/<имя>`. Тогда пароль `PG_ADMIN_USER` /
  `MSSQL_ADMIN_USER` будет знать только Vault. В песочнице это не делается,
  чтобы не сменить пароль вашей учётки.
- **Код DAG-ов**: команда, которая может положить файл в `dags/team_opera/`,
  получает доступ к секретам team_opera. Поэтому доступ к папкам DAG-ов (Git,
  CODEOWNERS, ревью) должен быть разделён по командам. Свои секреты команда
  по-прежнему может вывести в обход маскирования. Защита здесь в том, что
  пароли БД временные, обращения видны в аудите, а чужие секреты недоступны.
- **Статические секреты** (API-токены и т. п.) не временные: их нужно
  регулярно менять. Для облаков у Vault есть свои движки (AWS, Azure, GCP)
  с динамическими ключами.
- **Админы Airflow**: роль `Admin` даёт доступ ко всем DAG-ам и настройкам.
  Командам нужно выдавать командные роли, а `Admin` оставить для платформенной
  команды.
- **Изоляция воркеров**: в песочнице все контейнеры на одном хосте. Для
  сильной изоляции воркеры команд лучше разнести по разным хостам или
  namespace-ам Kubernetes.
