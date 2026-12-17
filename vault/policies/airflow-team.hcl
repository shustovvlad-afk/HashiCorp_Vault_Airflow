# Политика воркеров ВСЕХ команд — одна на всех. Только чтение секретов своей команды:
#   airflow/<команда>/<сервер>/<база>/<учётка>   (KV v2, mount "airflow")
#
# Команду Vault берёт не из запроса и не из DAG-а, а из метаданных сущности (identity
# entity), к которой администратор Vault привязал ServiceAccount воркера:
#   сущность team-mdm (metadata team=mdm) ← alias system:serviceaccount:airflow:airflow-worker-mdm
# У сущности без metadata.team шаблон не раскрывается, и путь в политику не попадает:
# незарегистрированный воркер не читает ничего.
path "airflow/data/{{identity.entity.metadata.team}}/*" {
  capabilities = ["read"]
}
