# Политика воркера команды mdm: только чтение секретов своей папки.
# Секрет: airflow/mdm/<сервер>/<база>/<учётка> (KV v2, mount "airflow").
path "airflow/data/mdm/*" {
  capabilities = ["read"]
}
