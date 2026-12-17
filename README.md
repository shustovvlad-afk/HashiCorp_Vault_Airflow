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
Airflow нет ни паролей, ни настроек Vault. Vault нужен только воркерам команд.

В песочнице две команды — `mdm` и `ai_office` — в одном Airflow. У каждой свой воркер,
а роль и политика в Vault **одни на все команды**: какой команде принадлежит воркер,
Vault определяет по его ServiceAccount (см. «Как Vault отличает команды»).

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
| DAG читает чужие секреты | Воркер входит в Vault по токену своего ServiceAccount. Политика `airflow-team` пускает только в `airflow/<команда воркера>/*`, чужой путь — ответ 403. Подменить папку команды в DAG-е (`VAULT_KV_PREFIX`) бесполезно: команду Vault берёт из ServiceAccount |
| DAG отправляет задачу на чужой воркер | Политика кластера назначает очередь по папке DAG-а (`dags/mdm/` → очередь `mdm`), `queue=` в DAG-е перезаписывается |
| Утёк токен ServiceAccount воркера | Токен Vault работает только из подсети воркеров (`token_bound_cidrs`) и живёт 15 минут. В Kubernetes токен пода короткоживущий и обновляется сам |
| Непонятно, кто и когда читал секрет | В Vault включён аудит: каждое чтение пишется в журнал |
| Все сидят в Airflow админами | Пользователь команды получает роль `mdm`: только свои DAG-и, без доступа к Connections и Variables |

### Как Vault отличает команды

Отдельной AppRole, роли или политики на команду нет:

| В Vault | Сколько | Что это |
|---|---|---|
| JWT-роль `airflow-worker` | одна | пускает токены ServiceAccount из namespace `airflow` |
| Политика `airflow-team` | одна | `airflow/data/{{identity.entity.metadata.team}}/*` — только чтение |
| Политика `airflow-team-admin` | одна | то же для людей-администраторов секретов: запись |
| Сущность `team-<команда>` | на команду | `metadata team=<команда>`, alias — ServiceAccount воркера команды |

```
воркер ai_office ── токен SA airflow-worker-ai-office ──► Vault: роль airflow-worker
                                                         сущность team-ai_office (team=ai_office)
                                                         политика airflow-team → airflow/ai_office/*
```

ServiceAccount, который не привязан к сущности команды, войдёт, но не прочитает
ничего: шаблон политики у него не раскрывается. Новая команда — это новая сущность
(и её секреты), а не новые роль и политика.

В Kubernetes токен ServiceAccount поду выдаёт кластер. В песочнице Kubernetes нет:
токен того же вида подписывает `vault-init` ключом из transit-движка `k8s-issuer`
([vault/issue_sa_token.sh](vault/issue_sa_token.sh)) и кладёт в том воркера по
стандартному пути `/var/run/secrets/kubernetes.io/serviceaccount/token`.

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

Секреты песочницы (все заводит `vault-init` из `.env`):

| Секрет | Что это | Откуда значения |
|---|---|---|
| `airflow/mdm/<PG_HOST>/bi_teams/mdm_reader` | Рабочая учётка: её читает DAG TO BE `mdm_to_be` | `PG_HOST`, `PG_PORT`, `MDM_PG_USER`, `MDM_PG_PASSWORD` |
| `airflow/ai_office/<PG_HOST>/bi_teams/ai_office_reader` | Рабочая учётка второй команды: её читает DAG `ai_office_to_be` | `PG_HOST`, `PG_PORT`, `AI_OFFICE_PG_USER`, `AI_OFFICE_PG_PASSWORD` |
| `airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner` | Пример структуры на реальных именах. Пароль придуманный, подключиться с ним нельзя | `DATAMART_PG_HOST`, `DATAMART_PG_PORT`, `DATAMART_PG_DB`, `DATAMART_PG_USER`, `DATAMART_PG_PASSWORD` |

Если пароль в `.env` пустой, `vault-init` этот секрет не создаёт.

### Схема

```
┌──────────────────────────────── Vault ─────────────────────────────────┐
│ JWT-роль airflow-worker и политика airflow-team — одни на все команды  │
│ сущность team-mdm       ← ServiceAccount airflow-worker-mdm            │
│ сущность team-ai_office ← ServiceAccount airflow-worker-ai-office      │
│ KV airflow/<команда>/<сервер>/<база>/<учётка>, audit.log               │
└───────────────▲───────────────────────────────────────▲────────────────┘
                │ токен SA, IP .102                     │ токен SA, IP .103
┌───────────────┴─────────────────┐    ┌────────────────┴────────────────┐
│ worker-mdm                      │    │ worker-ai-office                │
│ очередь mdm                     │    │ очередь ai_office               │
│ VAULT_KV_PREFIX=mdm             │    │ VAULT_KV_PREFIX=ai_office       │
└───────────────▲─────────────────┘    └────────────────▲────────────────┘
                │           Redis (Celery)              │
┌───────────────┴───────────────────────────────────────┴────────────────┐
│ scheduler: dags/mdm/ → очередь mdm, dags/ai_office/ → ai_office        │
│ webserver                     (оба без доступа к Vault)                │
└────────────────────────────────────────────────────────────────────────┘
```

Воркеры ходят в PostgreSQL bi_teams: mdm_reader читает только mdm.mdm_data,
ai_office_reader — только ai_office.ai_office_data.

## Что внутри

| Путь | Назначение |
|---|---|
| `docker-compose.vault.yml` | Стек Vault: `vault` (dev) и `vault-init`. Создаёт сеть `vault-airflow` и тома `vault-sa-mdm`, `vault-sa-ai_office` |
| `docker-compose.airflow.yml` | Стек Airflow (CeleryExecutor): метабаза, Redis, webserver, scheduler, воркеры `mdm` и `ai_office`, служебный `airflow-cli` |
| `vault/init.sh` | Настройка Vault: аудит, KV `airflow/`, JWT-роль `airflow-worker`, сущности команд, userpass `mdm_admin` и `ai_office_admin`, секреты |
| `vault/issue_sa_token.sh` | Только песочница: выпуск токена ServiceAccount (вместо Kubernetes) |
| `vault/policies/*.hcl` | Политики на все команды: `airflow-team` для воркеров (чтение), `airflow-team-admin` для людей (запись) |
| `lib/vault_db/` | Модуль для DAG-ов: `postgres_hook(server, database, login)` |
| `config/airflow_local_settings.py` | Политика кластера: папка DAG-а определяет очередь и права в UI |
| `docker/airflow/` | Образ Airflow (+ модуль `vault_db`), инициализация ролей и пользователей `mdm`, `ai_office` |
| `dags/mdm/` | TO BE `mdm_to_be` (`to_be.py`, пароль из Vault) и AS IS `mdm_as_is` (`as_is.py`, соединение `pg_bi_mdm` в метабазе) |
| `dags/ai_office/` | `ai_office_to_be`: своя таблица и попытки достать пароль `mdm` (все должны провалиться) |
| `scripts/check_sandbox.sh` | Проверка критериев готовности |
| `scripts/migrate_connections.py` | Перенос соединений из метабазы Airflow в Vault по новой структуре |
| `scripts/setup_team_tables.sh` | База `bi_teams`, таблицы `mdm.mdm_data` и `ai_office.ai_office_data`, учётки `mdm_reader` и `ai_office_reader` (для TO BE) |
| `scripts/setup_vault_test_db.sh` | База `vault_test`, таблица `test`, учётка `vault_test_user` (для AS IS) |

## Быстрый старт

Нужны Docker с Compose v2 (2.20+), около 3 ГБ свободной памяти для Docker и
свой PostgreSQL (в песочнице — на хосте, `host.docker.internal`).

Vault и Airflow — **два отдельных compose-стека**:

| Стек | Файл | Проект | Сервисы |
|---|---|---|---|
| Vault | `docker-compose.vault.yml` | `sandbox-vault` | `vault`, `vault-init` |
| Airflow | `docker-compose.airflow.yml` | `sandbox-airflow` | `airflow-db`, `redis`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `airflow-worker-mdm`, `airflow-worker-ai-office`, `airflow-cli` (профиль `tools`) |

Связь стеков — только через то, что создаёт стек Vault:

- **сеть `vault-airflow`**: в ней Vault и воркеры команд с фиксированными IP из
  `WORKERS_CIDR` (токен Vault работает только из этой подсети). Webserver, scheduler,
  метабаза и Redis — во внутренней сети стека Airflow и Vault не видят;
- **тома `vault-sa-<команда>`** с токеном ServiceAccount воркера. Их заполняет `vault-init`.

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
| `airflow-worker-ai-office` (1 задача) | 1 | 768 МБ | ~360 МБ |

Больше параллельности: `AIRFLOW_WORKER_CONCURRENCY` и `AIRFLOW_WEBSERVER_WORKERS`
в `.env` (тогда поднимите и лимиты памяти).

### 1. Настройка `.env`

```bash
./scripts/bootstrap_env.sh
```

Скрипт создаст `.env` со случайными ключами и паролями `MDM_PG_PASSWORD`, `AI_OFFICE_PG_PASSWORD`. Затем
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
# 1) Vault: сеть vault-airflow, тома с токенами воркеров, настройка Vault (vault-init)
docker compose -f docker-compose.vault.yml up -d
# 2) Airflow
docker compose -f docker-compose.airflow.yml up -d --build
# 3) База bi_teams, таблицы и учётки команд mdm и ai_office (пароли из .env)
./scripts/setup_team_tables.sh
```

Проверьте настройку Vault:

```bash
docker compose -f docker-compose.vault.yml logs vault-init
```

Должны быть строки:

```
[vault-init] JWT-роль airflow-worker (namespace airflow, подсеть 172.30.0.96/28)
[vault-init] сущность team-mdm (team=mdm) ← jwt: system:serviceaccount:airflow:airflow-worker-mdm
[vault-init] сущность team-ai_office (team=ai_office) ← jwt: system:serviceaccount:airflow:airflow-worker-ai-office
[vault-init] секрет записан: airflow/mdm/host.docker.internal/bi_teams/mdm_reader
[vault-init] секрет записан: airflow/ai_office/host.docker.internal/bi_teams/ai_office_reader
[vault-init] секрет записан: airflow/mdm/CLSBINDB02/bi_datamart_prod_01/svc_ddaa_owner
```

> Vault работает в dev-режиме и хранит данные в памяти. После **любого**
> перезапуска контейнера `vault` (рестарт Docker, смена его настроек) Vault пустой.
> Выполните:
>
> ```bash
> docker compose -f docker-compose.vault.yml up -d --force-recreate vault-init
> ```
>
> Команда заново настроит Vault и выдаст воркерам новые токены ServiceAccount (их
> срок — 30 дней; по истечении тоже перезапустите `vault-init`). Стек Airflow
> перезапускать не нужно.

### 3. Демо-DAG-и

Airflow: http://localhost:8080. Vault: http://localhost:8200.

| Логин | Пароль | Что видит |
|---|---|---|
| Airflow `admin` | `AIRFLOW_ADMIN_PASSWORD` из `.env` | всё |
| Airflow `mdm` | `AIRFLOW_TEAM_PASSWORD` | только DAG-и `dags/mdm/` |
| Airflow `ai_office` | `AIRFLOW_TEAM_PASSWORD` | только DAG-и `dags/ai_office/` |
| Vault `mdm_admin` (метод Username) | `VAULT_TEAM_ADMIN_PASSWORD` | только `airflow/mdm/` |
| Vault `ai_office_admin` (метод Username) | `VAULT_TEAM_ADMIN_PASSWORD` | только `airflow/ai_office/` |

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
  OK: ***/ai_office/host.docker.internal/bi_teams/ai_office_reader: Vault ответил 403 Forbidden
  OK: ***/other_team/any/db/user: Vault ответил 403 Forbidden
  OK: ***/mdm: Vault ответил 403 Forbidden
  OK: список секретов ***/: 403 Forbidden
```

`***` вместо `airflow` в путях — побочный эффект песочницы: пароль метабазы
тоже `airflow`, и Airflow маскирует его в логах.

#### Две команды: `ai_office_to_be`

```bash
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags unpause ai_office_to_be
docker compose -f docker-compose.airflow.yml exec airflow-scheduler airflow dags trigger ai_office_to_be
```

DAG второй команды читает свою таблицу, а потом пробует достать пароль `mdm_reader`
так, как мог бы автор DAG-а. Роль и политика Vault у него те же, что у `mdm`:

```
read_own_table:
  Подключение: host.docker.internal/bi_teams под ai_office_reader
  password: ***
  Значение из ai_office.ai_office_data: Данные команды AI Office (ai_office.ai_office_data)
try_steal_mdm:
  1. OK: в Vault нет секрета ***/ai_office/host.docker.internal/bi_teams/mdm_reader
  2. OK: VAULT_KV_PREFIX=mdm → Vault: нет доступа к ***/mdm/host.docker.internal/bi_teams/mdm_reader
  3. OK: ***/mdm/host.docker.internal/bi_teams/mdm_reader: Vault ответил 403 Forbidden
  4. Токен воркера: meta={'role': '***-worker', 'service_account_name': '***-worker-ai-office'}, policies=['***-team', 'default']
  Все попытки получить секрет mdm отклонены
run_on_mdm_queue:
  Запрошена очередь mdm, фактическая: ai_office, воркер с VAULT_KV_PREFIX=ai_office
```

1 — `vault_db` ищет учётку только в папке своей команды; 2 — подмена папки в окружении
задачи не помогает, команду Vault берёт из ServiceAccount; 3 — прямой запрос в Vault
с токеном воркера — 403; 4 — для Vault это воркер `airflow-worker-ai-office` с общей
политикой `airflow-team`. `run_on_mdm_queue` объявлена с `queue="mdm"`, но политика
кластера отправила её в очередь `ai_office`.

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
  [OK]   airflow-worker-ai-office: secrets backend пуст
3. Каждая команда получает доступ к своей базе и не видит секреты другой
  [OK]   airflow-worker-mdm: postgres_hook(mdm/host.docker.internal/bi_teams/mdm_reader) работает
  [OK]   airflow-worker-mdm: незаведённая учётка: секрета нет
  [OK]   airflow-worker-mdm: чужой секрет airflow/ai_office/host.docker.internal/bi_teams/ai_office_reader: 403
  [OK]   airflow-worker-mdm: чужая папка airflow/other_team: 403
  [OK]   airflow-worker-ai-office: postgres_hook(ai_office/host.docker.internal/bi_teams/ai_office_reader) работает
  [OK]   airflow-worker-ai-office: незаведённая учётка: секрета нет
  [OK]   airflow-worker-ai-office: чужой секрет airflow/mdm/host.docker.internal/bi_teams/mdm_reader: 403
  [OK]   airflow-worker-ai-office: чужая папка airflow/other_team: 403
4. Токен ServiceAccount работает только у воркера своей команды
  [OK]   токен воркера mdm с чужого адреса отклонён
  [OK]   незарегистрированный ServiceAccount: 403 на секреты обеих команд
5. Пароль в логах задач замаскирован
  [OK]   mdm_to_be: в логах password: *** и нет значения пароля
  [OK]   ai_office_to_be: в логах password: *** и нет значения пароля
6. Обращения к секретам пишутся в аудит Vault
  [OK]   записей об обращениях к секретам mdm: 110
  [OK]   записей об обращениях к секретам ai_office: 16
```

Перед проверкой запустите оба DAG-а: `mdm_to_be` и `ai_office_to_be` (пункт 5 смотрит их логи).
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

### Добавить команду (`team_c`)

Роль и политики Vault не меняются. Нужно:

1. `vault/init.sh`: добавить `team_c:airflow-worker-team-c` в `TEAMS` — `vault-init`
   создаст сущность `team-team_c` (`metadata team=team_c`) с alias-ом ServiceAccount
   воркера, выпустит воркеру токен и заведёт администратора `team_c_admin`.
2. `docker-compose.vault.yml`: том `sa-team-c` (`name: vault-sa-team_c`), смонтировать
   в `vault-init` как `/out/team_c`.
3. `docker-compose.airflow.yml`: тот же том как `external: true` и сервис
   `airflow-worker-team-c` по образцу `airflow-worker-ai-office` (очередь `team_c`,
   `VAULT_KV_PREFIX: team_c`, том в `/var/run/secrets/kubernetes.io/serviceaccount`,
   IP из `WORKERS_CIDR`).
4. `config/airflow_local_settings.py`: добавить `team_c` в `TEAMS`.
5. `docker/airflow/init.sh`: роль и пользователь `team_c`.
6. Папка `dags/team_c/`, секреты в `airflow/team_c/...`.

В Kubernetes пункты 1–3 — это сущность в Vault (одна команда `vault write`, см.
[doc/prod_install.md](doc/prod_install.md), шаг 1.5) и Deployment воркера со своим
ServiceAccount.

## Ограничения и переход на промышленный сервер

Песочница показывает механику. Для промышленного сервера нужно:

- **Vault не в dev-режиме**: хранилище Raft или Consul, TLS, auto-unseal
  (KMS/HSM), отзыв root-токена после настройки. Сейчас Vault доступен по HTTP.
- **Токены ServiceAccount**: в песочнице их подписывает сам Vault (transit
  `k8s-issuer`) и они живут 30 дней. В Kubernetes токен выдаёт кластер, он
  короткоживущий и обновляется сам. Вход — Kubernetes auth
  (`VAULT_AUTH_METHOD=kubernetes`: Vault проверяет токен через API кластера, токен
  удалённого пода сразу не работает) или JWT auth по ключам кластера
  (`oidc_discovery_url`). CA-сертификат Vault — `VAULT_CACERT`, см.
  [doc/prod_install.md](doc/prod_install.md).
- **Пароль виден коду задачи.** `postgres_hook` выполняется в процессе задачи,
  поэтому автор DAG-а может достать пароль в обход маскирования
  (`hook.connection.password[::-1]`). Защита: доступ только к секретам своей
  команды, привязка токена к подсети воркеров, аудит каждого чтения и **регулярная смена
  паролей** (поменять в БД и в Vault). Пароли статические: украденный работает
  до смены. Следующий шаг — Database Secrets Engine (static или dynamic role).
- **Код DAG-ов**: кто может положить файл в `dags/mdm/`, тот получает доступ к
  секретам mdm. Доступ к папкам DAG-ов (Git, CODEOWNERS, ревью) должен быть
  разделён по командам.
- **Админы Airflow**: роль `Admin` даёт доступ ко всем DAG-ам и настройкам.
  Командам — командные роли, `Admin` — платформенной команде.
