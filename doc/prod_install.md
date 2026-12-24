# Подключение Vault к промышленному Airflow: план внедрения

Актуализировано 24.12.2026 по реализации проекта. Это план адаптации для DevOps,
а не готовый манифест промышленной установки. Версии приложения, чарта и
зависимостей в проекте не изменены. [Архитектура в KB](https://kb.bi.group/c/K0I8sFxWUb),
[текущая песочница и команды](../README.md).

## Исходные данные и проверка окружения

| Компонент | Песочница | Ранее зафиксированный prod |
|---|---|---|
| Airflow | 2.8.4 | 2.10.3 |
| Python | 3.9 | 3.9 |
| Executor | KubernetesExecutor | KubernetesExecutor |
| Helm-чарт | airflow-stable/airflow 8.9.0 | airflow-stable/airflow 8.9.0 |
| Namespace / release песочницы | mdm-airflow / airflow | проверить перед внедрением |

Перед изменениями получить фактические `helm get values --all` и `helm get manifest`
для целевого релиза с явно заданными kube-context и namespace. Вывод может содержать
секреты: не публиковать его в Git/KB. Prod CI использует `--reuse-values`, поэтому
репозиторий не содержит полного эффективного values. Сверить образ, Dockerfile,
requirements и CI в `https://git.bi.group/mdm/airflow/airflow` (только чтение).
Снимок зависимостей — [bi_prod_requirements.txt](../docker/airflow/bi_prod_requirements.txt).

Используется чарт сообщества, поэтому настройки другого чарта нельзя копировать
без проверки. Текущая структура values — [k8s/airflow/values.yaml](../k8s/airflow/values.yaml).
Сначала проверить рендеринг именно версии 8.9.0. Песочные dev-Vault, hostPath,
локальную БД и настройки bootstrap не переносить в prod.

## Секреты и идентичности

Secrets Backend Airflow не настраивается. Модуль [vault_db](../lib/vault_db/__init__.py)
вызывается в поде задачи, входит через Kubernetes auth и создаёт Connection в памяти.
Database Secrets Engine пока не используется; пароли статические.

Mount KV v2 — `airflow`. Формат: платформа/окружение/тип кластера/секрет команды.

| Команда | VAULT_KV_PREFIX / metadata.secret_prefix | Секрет |
|---|---|---|
| mdm | prod/mdm/mdm | airflow/prod/mdm/mdm-superapp |
| ai_office | prod/mdm/aioffice | airflow/prod/mdm/aioffice-superapp |

Поля: `host`, `database`, `login`, `password`, `port`, `conn_type`.
`prod` в песочнице — имя согласованного пути, БД остаётся тестовой `vault_test`.
`airflow/prod/mdm/mdm-datamart` — пример с вымышленным паролем, а не рабочие prod-креды.

```python
from vault_db import postgres_hook
hook = postgres_hook(server="host.docker.internal", database="vault_test", login="mdm_reader")
```

По умолчанию суффикс `superapp`; другой передаётся как `secret_name="datamart"`.
Модуль читает `airflow/<VAULT_KV_PREFIX>-<secret_name>` и проверяет соответствие
сервера, базы и логина. Для prod согласовать реальные значения; новых учёток этот
план сам по себе не создаёт.

Роль `airflow-worker` и политики общие для команд. ServiceAccount каждой команды
привязывается через alias Kubernetes auth к сущности `team-<команда>`; значение
`metadata.secret_prefix` задаёт доверенный администратор. Правило чтения:

```hcl
path "airflow/data/{{identity.entity.metadata.secret_prefix}}-*" {
  capabilities = ["read"]
}
```

Полные политики: [airflow-team.hcl](../vault/policies/airflow-team.hcl) и
[airflow-team-admin.hcl](../vault/policies/airflow-team-admin.hcl).
Администраторы секретов могут видеть имена обеих команд через `list`, но читать
и менять только свои секреты; у подов задач `list` отсутствует. Не выдавать
командам возможность менять metadata сущностей, auth-роли или политики.

## Vault и промышленная инфраструктура

1. Определить адрес Vault, namespace (если используется), CA, способ unseal,
   постоянное хранилище, резервное копирование и ответственных за восстановление.
   Проверить TLS с доверенным CA; не отключать проверку сертификатов.
2. Настроить Kubernetes auth под целевой кластер и TokenReview. Привязки роли
   ограничить согласованными ServiceAccount и namespace; проверить alias и его mount accessor. В песочнице используется
   `alias_name_source=serviceaccount_name`: alias имеет вид `namespace/ServiceAccount`. За основу настройки взять
   [vault/init.sh](../vault/init.sh), но не запускать его целиком против prod:
   он предназначен для песочницы и записывает секреты из `.env`.
3. Настроить постоянный аудит и его доставку в систему мониторинга; проверить
   чтение, отказы и обработку недоступного audit sink. `emptyDir` песочницы не
   является долговременным журналом. Не переносить root-токен в Airflow.
4. Для людей согласовать корпоративный OIDC/LDAP и отдельные идентичности.
   Песочный userpass и общий `VAULT_TEAM_ADMIN_PASSWORD` не дают независимых
   паролей администраторов команд. Авторизацию политиками проверять отдельно
   от успешной аутентификации.
5. Ограничить сеть. Текущая NetworkPolicy разрешает все поды namespace `vault`
   и поды `mdm-airflow` с `vault-client=true`. Изменение namespace требует
   согласованного изменения селекторов и auth-привязок. Публикация порта Vault
   на хост и port-forward обходят проверяемый сетевой путь; проверки выполнять
   без проброса. Для prod согласовать допустимые административные маршруты.

## Airflow и границы доверия

В образ включаются `lib/vault_db`, hvac и совместимые провайдеры Airflow согласно
существующим requirements и constraints Python 3.9. Обновление версий не является
частью этой инструкции. Проверить зависимости в тестовом образе.

[airflow_local_settings.py](../config/airflow_local_settings.py) назначает права DAG-а
по папке команды, заменяет `executor_config` и в scheduler проверяет соответствие
ServiceAccount, метки и префикса команде из метабазы. Дополнительная команда требует
изменений всех перечисленных в README мест, а не одной папки или политики.

Отдельный DAG processor задаётся через `extraManifests`; scheduler использует
`standalone_dag_processor`. Processor не имеет Kubernetes RBAC и не монтирует
токен SA. ServiceAccount задач команд тоже без прав создавать поды.

У чарта 8.9.0 ServiceAccount `airflow` общий для scheduler и webserver и имеет
права на поды. Webserver и scheduler считаются доверенными компонентами; нельзя
утверждать, что webserver лишён этих прав. Общая метабаза и выполнение Python
не дают строгой границы безопасности между произвольными недоверенными DAG-ами.
Для такой модели угроз отдельно проработать разделение экземпляров и метабаз.
Пулы и очереди сами по себе идентичности Vault не изолируют.

## Перенос Connections и проверка

Сначала инвентаризировать Connections, владельцев, пользователей и зависимости
DAG-ов, не выгружая пароли в отчёт. Сделать защищённую резервную копию и согласовать
откат. [migrate_connections.py](../scripts/migrate_connections.py) принимает
`--team`, `--conn-id`, `--secret-name`; без последнего суффикс равен conn_id.
Запись использует CAS=0 и не перезаписывает существующий секрет.

`--delete` удаляет connection только после успешной записи. Если сначала запустить
без `--delete`, повторный запуск с ним остановится на CAS и connection не удалит.
После пробной миграции проверить чтение из пода нужной команды и отдельно согласовать
удаление проверенного connection; не обходить CAS ради удаления.

Проверить свою БД и отказы другой команде, среде, кластеру и старым путям; попытку
подмены SA, маскирование, записи аудита, работу после ротации и откат.
Песочные [test_pod_policy.py](../scripts/test_pod_policy.py),
[test_vault_db.py](../scripts/test_vault_db.py) и
[check_sandbox.sh](../scripts/check_sandbox.sh) — исходные проверки, не доказательство
полной промышленной изоляции. Привязать результаты к конкретным запускам DAG-ов.

В TO BE пароли не хранятся в метабазе. AS IS `pg_bi_mdm` в песочнице сохранён
намеренно: критерий отсутствия всех паролей там пока не выполнен. Динамические
учётки, автоматическая ротация и промышленная устойчивость — отдельные работы.
Маскирование зарегистрированного пароля не предотвращает его намеренный вывод
в изменённом виде произвольным кодом задачи.
