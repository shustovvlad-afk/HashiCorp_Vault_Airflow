# Airflow + HashiCorp Vault: песочница

Песочница к задаче из [AGENTS.md](AGENTS.md): пароли к базам данных не хранятся
в Airflow. DAG знает только **сервер, базу и учётку**, а пароль в момент
выполнения задачи выдаёт Vault через Python-модуль `vault_db`.

```python
from vault_db import postgres_hook

hook = postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")
hook.get_first("SELECT ...")
```

Airflow о Vault не знает: secrets backend не настроен, в конфиге, метабазе и UI
Airflow нет ни паролей, ни настроек Vault. Vault нужен только воркеру команды.

### AS IS и TO BE

В `dags/mdm/` лежат два DAG-а, которые читают таблицу в PostgreSQL. Разница — где пароль:

```python
# AS IS — dags/mdm/as_is.py, DAG mdm_as_is
# Соединение pg_bi_mdm с паролем лежит в метабазе Airflow (Admin → Connections).
hook = PostgresHook(postgres_conn_id="pg_bi_mdm")

# TO BE — dags/mdm/to_be.py, DAG mdm_to_be
# Соединения в Airflow нет: пароль выдаёт Vault воркеру команды mdm.
hook = postgres_hook(server="host.docker.internal", database="bi_teams", login="mdm_reader")
```

| | AS IS: `mdm_as_is` | TO BE: `mdm_to_be` |
|---|---|---|
| Что знает DAG | `conn_id` `pg_bi_mdm` | сервер, база, учётка |
| Где пароль | таблица `connection` метабазы Airflow | `airflow/mdm/<сервер>/<база>/<учётка>` в Vault |
| Кто видит пароль | все, у кого есть доступ к Connections в UI, `airflow connections get` или к метабазе; код DAG-а **любой** команды | только код задачи на воркере mdm (политика Vault) и администратор секретов `mdm_admin` |
| Аудит чтения | нет | аудит-лог Vault |
| База в песочнице | `vault_test` под `vault_test_user` (`setup_vault_test_db.sh`) | `bi_teams`, таблица `mdm.mdm_data` под `mdm_reader` (`setup_team_tables.sh`) |

В prod соединение `pg_bi_mdm` — это `CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`.
После переноса в Vault DAG вызывает
`postgres_hook(server="CLSBINDB02", database="bi_datamart_prod_01", login="svc_ddaa_owner")`.

## Что это решает

| Угроза | Что сделано в песочнице |
|---|---|
| Пароль лежит в метабазе Airflow, его видно в UI и через `airflow connections get` | Пароли лежат только в Vault (KV v2). В таблице `connection` паролей нет |
| `print(password)` в DAG-е | В логе выводится `***` (модуль регистрирует пароль в маскировщике Airflow) |
| DAG читает чужие секреты | Воркер команды входит в Vault своей AppRole, политика пускает только в `airflow/mdm/*`. Чужой путь — ответ 403. Папку команды задаёт воркер, а не DAG |
| DAG отправляет задачу на чужой воркер | Политика кластера назначает очередь по папке DAG-а (`dags/mdm/` → очередь `mdm`) |
| Утекли `role_id`/`secret_id` воркера | Вход и токен привязаны к IP воркера (`*_bound_cidrs`). С другого адреса Vault их не примет |
| Непонятно, кто и когда читал секрет | В Vault включён аудит: каждое чтение пишется в журнал |
| Все сидят в Airflow админами | Пользователь команды получает роль `mdm`: только свои DAG-и, без доступа к Connections и Variables |

### Структура секретов в Vault

```
Secrets / airflow /                    ← хранилище KV v2
  mdm /                                ← команда (политика mdm)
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
- Каждая команда читает и меняет только свою папку `airflow/<команда>/`. Сейчас
  команда одна — `mdm`.
- Пароль меняется новой версией секрета (тот же путь), одновременно со сменой
  пароля в базе.

Секреты песочницы (оба заводит `vault-init` из `.env`):

| Секрет | Что это | Откуда значения |
|---|---|---|
| `airflow/mdm/<PG_HOST>/bi_teams/mdm_reader` | Рабочая учётка: её читает DAG TO BE `mdm_to_be` | `PG_HOST`, `PG_PORT`, `MDM_PG_USER`, `MDM_PG_PASSWORD` |
| `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner` | Пример структуры на реальных именах. Пароль придуманный, подключиться с ним нельзя | `DATAMART_PG_HOST`, `DATAMART_PG_PORT`, `DATAMART_PG_DB`, `DATAMART_PG_USER`, `DATAMART_PG_PASSWORD` |

Если пароль в `.env` пустой, `vault-init` этот секрет не создаёт.

### Схема

```
                  ┌────────────── Vault ───────────────┐
                  │ KV airflow/mdm/<сервер>/<база>/<уч>│
                  │ AppRole mdm (привязка к IP)        │
                  │ audit.log                          │
                  └───────────────▲────────────────────┘
                     AppRole mdm  │ (IP 172.30.0.102)
             ┌────────────────────┴──────────────────┐
             │ worker-mdm, очередь mdm               │
             │ from vault_db import postgres_hook    │──── SQL ───► PostgreSQL
             └──────────▲────────────────────────────┘             bi_teams.mdm.mdm_data
                        │ Redis (Celery)                           (только mdm_reader)
┌───────────────────────┴───────────────────────────────┐
│ scheduler: DAG из dags/mdm/ → очередь mdm             │
│ webserver                    (оба без доступа к Vault)│
└───────────────────────────────────────────────────────┘
```

## Что внутри

| Путь | Назначение |
|---|---|
| `docker-compose.vault.yml` | Стек Vault: `vault` (dev) и `vault-init`. Создаёт сеть `vault-airflow` и том `vault-approle-mdm` |
| `docker-compose.airflow.yml` | Стек Airflow (CeleryExecutor): метабаза, Redis, webserver, scheduler, воркер `mdm`, служебный `airflow-cli` |
| `vault/init.sh` | Настройка Vault: аудит, KV `airflow/`, AppRole `mdm`, userpass `mdm_admin`, секреты `mdm_reader` и `svc_ddaa_owner` |
| `vault/policies/*.hcl` | Политики: `mdm` для воркера (чтение), `mdm-admin` для человека (запись) |
| `lib/vault_db/` | Модуль для DAG-ов: `postgres_hook(server, database, login)` |
| `config/airflow_local_settings.py` | Политика кластера: папка DAG-а определяет очередь и права в UI |
| `docker/airflow/` | Образ Airflow (+ модуль `vault_db`), инициализация роли и пользователя `mdm` |
| `dags/mdm/` | TO BE `mdm_to_be` (`to_be.py`, пароль из Vault) и AS IS `mdm_as_is` (`as_is.py`, соединение `pg_bi_mdm` в метабазе) |
| `scripts/check_sandbox.sh` | Проверка критериев готовности |
| `scripts/migrate_connections.py` | Перенос соединений из метабазы Airflow в Vault по новой структуре |
| `scripts/setup_team_tables.sh` | База `bi_teams`, таблица `mdm.mdm_data`, учётка `mdm_reader` (для TO BE) |
| `scripts/setup_vault_test_db.sh` | База `vault_test`, таблица `test`, учётка `vault_test_user` (для AS IS) |

## Быстрый старт

Нужны Docker с Compose v2 (2.20+), около 2,5 ГБ свободной памяти для Docker и
свой PostgreSQL (в песочнице — на хосте, `host.docker.internal`).

Vault и Airflow — **два отдельных compose-стека**:

| Стек | Файл | Проект | Сервисы |
|---|---|---|---|
| Vault | `docker-compose.vault.yml` | `sandbox-vault` | `vault`, `vault-init` |
| Airflow | `docker-compose.airflow.yml` | `sandbox-airflow` | `airflow-db`, `redis`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `airflow-worker-mdm`, `airflow-cli` (профиль `tools`) |

Связь стеков — только через то, что создаёт стек Vault:

- **сеть `vault-airflow`**: в ней Vault и воркер `mdm` с фиксированным IP (к нему
  привязана AppRole). Webserver, scheduler, метабаза и Redis — во внутренней
  сети стека Airflow и Vault не видят;
- **том `vault-approle-mdm`** с `role_id` и `secret_id` воркера. Его заполняет `vault-init`.

Поэтому стек Vault запускается первым.

Лимиты ресурсов (`deploy.resources.limits`) подобраны под ноутбук с 8 ГБ:

| Сервис | CPU | Память | Обычно занято |
|---|---|---|---|
| `vault` | 0.5 | 384 МБ | ~60 МБ + файловый кэш |
| `vault-init` (разовый) | 0.5 | 256 МБ | — |
| `airflow-db` | 0.5 | 256 МБ | ~95 МБ |
| `redis` | 0.25 | 64 МБ | ~11 МБ |
| `airflow-init` (разовый) | 1 | 768 МБ | — |
| `airflow-webserver` (1 процесс gunicorn) | 1 | 1 ГБ | ~730 МБ |
| `airflow-scheduler` (1 парсер DAG-ов) | 1 | 768 МБ | ~250 МБ |
| `airflow-worker-mdm` (1 задача) | 1 | 768 МБ | ~360 МБ |

Больше параллельности: `AIRFLOW_WORKER_CONCURRENCY` и `AIRFLOW_WEBSERVER_WORKERS`
в `.env` (тогда поднимите и лимиты памяти).

### 1. Настройка `.env`

```bash
./scripts/bootstrap_env.sh
```

Скрипт создаст `.env` со случайными ключами и паролем `MDM_PG_PASSWORD`. Затем
укажите свой PostgreSQL:

- `PG_HOST`: по умолчанию `host.docker.internal`, то есть машина, на которой
  запущен Docker. Это же имя становится частью пути секрета в Vault и
  значением `server` в DAG-е.
- `PG_ADMIN_USER` / `PG_ADMIN_PASSWORD`: пользователь, которым
  `setup_team_tables.sh` создаёт базу, таблицу и учётку. Vault и Airflow его не получают.
- `DATAMART_PG_*`: сервер, база, учётка и пароль для примера
  `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`. Без
  `DATAMART_PG_PASSWORD` этот секрет не создаётся, на работу песочницы это не влияет.
- PostgreSQL должен принимать подключения из Docker-сети: `listen_addresses = '*'`
  и строка в `pg_hba.conf` для подсети Docker
  (например, `host all all 172.16.0.0/12 scram-sha-256`).

### 2. Запуск

```bash
# 1) Vault: сеть vault-airflow, том AppRole, настройка Vault (vault-init)
docker compose -f docker-compose.vault.yml up -d
# 2) Airflow
docker compose -f docker-compose.airflow.yml up -d --build
# 3) База bi_teams, таблица mdm.mdm_data, учётка mdm_reader (пароль из .env)
./scripts/setup_team_tables.sh
```

Проверьте настройку Vault:

```bash
docker compose -f docker-compose.vault.yml logs vault-init
```

Должны быть строки `секрет записан: airflow/mdm/host.docker.internal/bi_teams/mdm_reader`
и `секрет записан: airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner`.

> Vault работает в dev-режиме и хранит данные в памяти. После **любого**
> перезапуска контейнера `vault` (рестарт Docker, смена его настроек) Vault пустой.
> Выполните:
>
> ```bash
> docker compose -f docker-compose.vault.yml up -d --force-recreate vault-init
> ```
>
> Команда заново настроит Vault и выдаст воркеру новый `secret_id`. Стек Airflow
> перезапускать не нужно.

### 3. Демо-DAG-и

Airflow: http://localhost:8080. Vault: http://localhost:8200.

| Логин | Пароль | Что видит |
|---|---|---|
| Airflow `admin` | `AIRFLOW_ADMIN_PASSWORD` из `.env` | всё |
| Airflow `mdm` | `AIRFLOW_TEAM_PASSWORD` | только DAG-и `dags/mdm/` |
| Vault `mdm_admin` (метод Username) | `VAULT_TEAM_ADMIN_PASSWORD` | только `airflow/mdm/` |

DAG-и появляются в списке примерно через минуту после запуска.

#### TO BE: `mdm_to_be`

```bash
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags unpause mdm_to_be
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger mdm_to_be
```

Что будет в логах `mdm_to_be`:

```
read_own_table:
  Подключение: host.docker.internal/bi_teams под mdm_reader
  password: ***
  Значение из mdm.mdm_data: Данные команды МДМ (mdm.mdm_data)
check_isolation:
  OK: в Vault нет секрета ***/mdm/host.docker.internal/bi_teams/postgres
  OK: ***/other_team/any/db/user: Vault ответил 403 Forbidden
  OK: список секретов ***/: 403 Forbidden
```

`***` вместо `airflow` в путях — побочный эффект песочницы: пароль метабазы
тоже `airflow`, и Airflow маскирует его в логах.

#### AS IS: `mdm_as_is`

Пример показывает, как было до Vault, поэтому соединение заводится **в метабазе
Airflow** вручную, его нет в `init`-скриптах:

```bash
# 1) База vault_test, таблица test, учётка vault_test_user (пароль VAULT_TEST_PG_PASSWORD из .env)
./scripts/setup_vault_test_db.sh

# 2) Соединение pg_bi_mdm в метабазе Airflow (то же можно сделать в UI: Admin → Connections)
set -a; . ./.env; set +a
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow connections add pg_bi_mdm \
  --conn-type postgres --conn-host "$PG_HOST" --conn-port "${PG_PORT:-5432}" \
  --conn-schema vault_test --conn-login "$VAULT_TEST_PG_USER" --conn-password "$VAULT_TEST_PG_PASSWORD"

# 3) Запуск
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags unpause mdm_as_is
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger mdm_as_is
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
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow connections delete pg_bi_mdm
```

### 4. Проверка критериев готовности

```bash
./scripts/check_sandbox.sh
```

```
1. В метабазе Airflow нет паролей соединений
  [OK]   соединений с паролями: 0
2. Airflow не зависит от Vault: secrets backend не настроен
  [OK]   airflow-scheduler: secrets backend пуст
  [OK]   airflow-webserver: secrets backend пуст
  [OK]   airflow-worker-mdm: secrets backend пуст
3. Воркер mdm получает доступ к своей базе и не видит чужие секреты
  [OK]   postgres_hook(host.docker.internal/bi_teams/mdm_reader): подключение работает
  [OK]   незаведённая учётка: секрета нет
  [OK]   чужая папка airflow/other_team: 403 Forbidden
4. Украденные role_id/secret_id не работают с другого адреса
  [OK]   вход по AppRole mdm с чужого IP отклонён
5. Пароль в логах задач замаскирован
  [OK]   в логах password: *** и нет значения пароля
6. Обращения к секретам пишутся в аудит Vault
  [OK]   записей о чтении секретов mdm: 10
```

Пункт 1 падает, пока в метабазе есть соединение `pg_bi_mdm` из примера AS IS (см. «AS IS: `mdm_as_is`» выше).

Аудит-лог Vault:

```bash
docker compose -f docker-compose.vault.yml exec vault tail -f /vault/logs/audit.log
```

### Остановка

Сначала Airflow (он использует сеть и том стека Vault), потом Vault:

```bash
docker compose -f docker-compose.airflow.yml down -v
docker compose -f docker-compose.vault.yml down -v
```

## Как с этим работать

### Добавить доступ к базе

1. Администратор секретов команды входит в Vault (UI http://localhost:8200,
   метод **Username**, `mdm_admin`) и создаёт секрет
   `airflow/mdm/<сервер>/<база>/<учётка>` с полем `password`
   (и `port`, если не 5432). В UI: Secrets → airflow → mdm → Create secret, путь
   `<сервер>/<база>/<учётка>`. Из консоли, на примере `svc_ddaa_owner`:

   ```bash
   vault kv put airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner password='...' port=5432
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
T=$(docker compose -f docker-compose.vault.yml exec -T -e VAULT_ADDR=http://127.0.0.1:8200 vault \
      vault login -field=token -method=userpass username=mdm_admin)
```

```bash
docker compose -f docker-compose.airflow.yml run --rm -e VAULT_TOKEN="$T" \
  airflow-cli python /scripts/migrate_connections.py \
  --team mdm --conn-id my_pg --conn-id my_pg2 --delete
```

Скрипт кладёт соединение в `airflow/mdm/<host>/<schema>/<login>` и печатает,
какой вызов `postgres_hook(...)` подставить в DAG вместо `conn_id`. Без
`--delete` соединения только копируются, `--dry-run` показывает, что будет
записано. `airflow-cli` — служебный контейнер (профиль `tools`): он видит
метабазу и Vault, токен передаётся явно.

### Добавить вторую команду (`team_c`)

Сейчас команда одна, но механизм разделения сохранён:

1. `vault/policies/team_c.hcl` и `team_c-admin.hcl` — по образцу `mdm`.
2. `vault/init.sh`: `setup_approle team_c "$TEAM_C_WORKER_IP"`, пользователь `team_c_admin`.
3. `docker-compose.vault.yml`: том `approle-team-c` (`name: vault-approle-team_c`),
   смонтировать в `vault-init` как `/out/team_c`, передать `TEAM_C_WORKER_IP`.
4. `docker-compose.airflow.yml`: тот же том как `external: true` и сервис
   `airflow-worker-team-c` по образцу `airflow-worker-mdm` (очередь `team_c`,
   `VAULT_KV_PREFIX: team_c`, свой IP в сети `vault-airflow` вне
   `SANDBOX_IP_RANGE`, лимиты ресурсов).
5. `config/airflow_local_settings.py`: добавить `team_c` в `TEAMS`.
6. `docker/airflow/init.sh`: роль и пользователь `team_c`.
7. Папка `dags/team_c/`.

## Ограничения и переход на промышленный сервер

Песочница показывает механику. Для промышленного сервера нужно:

- **Vault не в dev-режиме**: хранилище Raft или Consul, TLS, auto-unseal
  (KMS/HSM), отзыв root-токена после настройки. Сейчас Vault доступен по HTTP.
- **Доставка secret_id**: в песочнице он лежит в файле без срока действия.
  В промышленной среде лучше Kubernetes auth: `vault_db` его поддерживает
  (`VAULT_AUTH_METHOD=kubernetes`, `VAULT_K8S_ROLE`, CA-сертификат — `VAULT_CACERT`),
  см. [doc/prod_install.md](doc/prod_install.md). Если остаётся AppRole — Vault Agent
  (auto-auth + response wrapping), а у secret_id должен быть TTL и ротация.
- **Пароль виден коду задачи.** `postgres_hook` выполняется в процессе задачи,
  поэтому автор DAG-а может достать пароль в обход маскирования
  (`hook.connection.password[::-1]`). Защита: доступ только к секретам своей
  команды, привязка AppRole к IP, аудит каждого чтения и **регулярная смена
  паролей** (поменять в БД и в Vault). Пароли статические: украденный работает
  до смены. Следующий шаг — Database Secrets Engine (static или dynamic role).
- **Код DAG-ов**: кто может положить файл в `dags/mdm/`, тот получает доступ к
  секретам mdm. Доступ к папкам DAG-ов (Git, CODEOWNERS, ревью) должен быть
  разделён по командам.
- **Админы Airflow**: роль `Admin` даёт доступ ко всем DAG-ам и настройкам.
  Командам — командные роли, `Admin` — платформенной команде.
