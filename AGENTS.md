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
| `docker-compose.yml` | Vault (dev), Airflow 2.10 (CeleryExecutor), воркеры `team_a`/`team_b`, тестовые БД (профиль `local-db`) |
| `vault/init.sh`, `vault/policies/`, `vault/sql/` | Настройка Vault: аудит, KV v2 `airflow/`, AppRole, userpass, политики, Database Secrets Engine |
| `lib/vault_team_backend/` | Secrets backend: `VaultBackend` + AppRole из файлов + поле `vault_dynamic_role` |
| `config/airflow_local_settings.py` | Cluster policy: `dags/<team>/` → очередь `<team>` и `access_control` |
| `docker/airflow/` | Образ Airflow, инициализация ролей и пользователей |
| `dags/team_a/`, `dags/team_b/` | Демо-DAG-и, в т. ч. `team_a_cross_team_attempt` (проверка изоляции) |
| `scripts/check_sandbox.sh` | Проверка критериев готовности |
| `scripts/migrate_connections.py` | Перенос соединений из метабазы Airflow в Vault |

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
