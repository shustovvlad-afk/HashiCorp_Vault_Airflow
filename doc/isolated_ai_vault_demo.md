# Тест: изолированный AI-Office не читает секреты MDM

DAG: `ai_office_isolated_vault_demo`, файл
`dags/ai_office/isolated_vault_demo.py`. Версии Airflow и существующих библиотек
не меняются. Под задачи Airflow запускает отдельный Python-контейнер.

## Проверки

1. Собственный `airflow/prod/mdm/aioffice-superapp` читается; пароль не выводится.
2. `mdm-superapp` и `mdm-datamart` возвращают именно HTTP 403. Ответ 404,
   недоступность Vault или отказ на собственный секрет — ошибка теста.
3. Подмена клиентской переменной `VAULT_KV_PREFIX` на MDM не даёт доступа.
4. Подстановка имени ServiceAccount MDM в запрос входа не меняет идентичность:
   Vault использует удостоверенный JWT AI-Office. Повторный запрос MDM — HTTP 403.
5. Vault capabilities запрещают MDM и управление сущностями, alias и общей ролью.
6. Метабаза недоступна контейнеру, но доступна доверенным задачам до и после теста.
7. Администратор отдельно проверяет RBAC внешнего SA: нельзя создавать поды,
   читать Kubernetes Secrets MDM, запрашивать токен SA MDM или impersonate его.
8. Оба выданных Vault-токена отзываются, включая ветки ошибок.

## Изоляция

Namespace `airflow-ai-vault-test`, SA `ai-office-isolated`, Pod Security restricted,
лимит контейнера 64 MiB / 100m CPU. Egress — только DNS и Vault. В поде нет Airflow,
реквизитов метабазы или томов проекта. Для Vault монтируется стандартный JWT своего
ServiceAccount; сам SA не получает RoleBinding. Доступ к API Kubernetes по сети
не открывается, RBAC проверяется администратором через `kubectl auth can-i`.

Общая роль Vault `airflow-worker` временно допускает дополнительный namespace.
Общая политика `airflow-team` не меняется. Отдельная **тестовая сущность** получает
только `metadata.secret_prefix=prod/mdm/aioffice`; существующие сущности/alias команд
не меняются. Нельзя привязать второй alias того же auth mount к текущей сущности,
поэтому используется временная сущность, а не замена рабочего alias AI-Office.
Существующие пароли и учётки БД не создаются, не меняются и не удаляются.

RoleBinding позволяет задачам `airflow-worker-ai-office` управлять подами только
в тестовом namespace. Это право относится ко всем задачам с этим SA. Не добавлять
туда чужие секреты, MDM-идентичности или дополнительные разрешающие политики.

## Запуск на Mac

Перед передачей файлов проверить ветку, status и remote согласно AGENTS.md.
Из корня проекта на Mac, с работающим dev-Vault и k3d:

```bash
python3 scripts/isolated_ai_vault_admin.py setup
python3 scripts/isolated_ai_vault_admin.py verify
```

Скрипт использует явно заданный context `k3d-vault-airflow`. Административная
авторизация берётся только внутри dev-Vault pod, root-токен не передаётся DAG-у.
Снимок общей роли и ID тестовой сущности сохраняются в игнорируемом файле
`infosec/isolated-ai-vault-state.json` для восстановления. Не удалять его до cleanup.
При частичной ошибке setup сначала выполнить cleanup, не повторять setup вслепую.

В UI снять паузу `ai_office_isolated_vault_demo` и запустить вручную. Все три задачи
должны быть success. Итоговая строка:

```text
PASS: AI Office reads its own secret; MDM denied; Vault tokens revoked
```

Дождаться завершения, поставить DAG на паузу, затем:

```bash
python3 scripts/isolated_ai_vault_admin.py cleanup
```

Cleanup удаляет тестовую сетевую политику в namespace Vault, тестовый namespace
с RoleBinding и тестовую сущность; восстанавливает общую роль. Если роль независимо
изменили во время теста, автоматическое восстановление останавливается, снимок
сохраняется для сверки. Не запускать vault-init и не пересоздавать Vault во время теста.

## Что результат не доказывает

Это проверка **внешнего контейнера** с фиксированной идентичностью AI-Office.
Автор произвольного Python DAG-а в общем Airflow 2.x по-прежнему имеет возможности
процесса Airflow. Для целевой модели DAG-обёртку и назначение идентичности контролирует
платформа. Этот тест не является доказательством полной изоляции произвольных DAG-ов,
не сканирует все пути атак и не проверяет подключение к прикладной БД.

## Фактический результат — 24.12.2026

На Mac, context `k3d-vault-airflow`, выполнен запуск
`ai_office_mdm_isolation_20261224_01`: **success, 3 из 3 задач**.
Последняя задача завершилась в 13:46:27 UTC. Airflow 2.8.4 и Kubernetes provider
8.0.1 не обновлялись. Десять автономных тестов прошли на Windows и Mac.

| Проверка | Результат |
|---|---|
| Собственный секрет AI-Office | Прочитан, значение не выведено |
| mdm-superapp и mdm-datamart | HTTP 403 |
| Подмена VAULT_KV_PREFIX на MDM | HTTP 403 |
| Подстановка имени ServiceAccount MDM в login | Идентичность осталась AI-Office; MDM — HTTP 403 |
| Изменение Vault entity, alias, роли | capabilities = deny |
| Метабаза из контейнера | TCP заблокирован |
| Метабаза из доверенных задач до/после | Доступна |
| Создание подов, чтение Secrets MDM, выдача токена MDM, impersonation | Kubernetes RBAC: no |

Наличие всех трёх целевых секретов подтверждено администратором через KV metadata,
без чтения паролей MDM. Аудит отфильтрован по ID временной сущности AI-Office:

- `airflow/data/prod/mdm/aioffice-superapp`: 1 успешное чтение;
- `airflow/data/prod/mdm/mdm-superapp`: 3 отказа;
- `airflow/data/prod/mdm/mdm-datamart`: 1 отказ;
- `auth/kubernetes/login`: 2 успешных входа;
- `auth/token/revoke-self`: 2 успешных отзыва.

Первичная административная проверка обнаружила неподдерживаемый флаг kubectl
`--resource-name`; синтаксис исправлен на `resource/name` и `--subresource=token`.
После исправления все RBAC-проверки подтвердили запрет; сам DAG прошёл с первого запуска.

После теста DAG поставлен на паузу, временные сущность, namespace, RoleBinding и
дополнительная NetworkPolicy удалены. Общая роль Vault восстановлена и сравнена
со снимком до теста. Существующие политики, alias команд и значения секретов
не менялись. Для повторного запуска выполнить setup и снять паузу DAG.
