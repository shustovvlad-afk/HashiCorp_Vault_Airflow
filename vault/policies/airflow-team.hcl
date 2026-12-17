# Политика подов задач ВСЕХ команд — одна на всех. Только чтение секретов своей команды:
#   airflow/<команда>/<сервер>/<база>/<учётка>   (KV v2, mount "airflow")
#
# Команду Vault берёт не из запроса и не из DAG-а, а из метаданных сущности (identity
# entity), к которой администратор Vault привязал ServiceAccount подов задач команды:
#   сущность team-mdm (metadata team=mdm) ← alias kubernetes: airflow/airflow-worker-mdm
# У сущности без metadata.team шаблон не раскрывается, и путь в политику не попадает:
# под с ServiceAccount, не привязанным к команде, не читает ничего.
path "airflow/data/{{identity.entity.metadata.team}}/*" {
  capabilities = ["read"]
}
