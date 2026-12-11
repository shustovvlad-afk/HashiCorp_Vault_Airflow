# Политика воркера команды team_opera: только свои секреты.

# Соединения и переменные Airflow команды (KV v2, mount "airflow").
path "airflow/data/team_opera/*" {
  capabilities = ["read"]
}

# Временные учётки своей БД (Database Secrets Engine).
path "database/creds/team_opera_pg" {
  capabilities = ["read"]
}
