# Политика воркера команды team_b: только свои секреты.

# Соединения и переменные Airflow команды (KV v2, mount "airflow").
path "airflow/data/team_b/*" {
  capabilities = ["read"]
}

# Временные учётки своей БД (Database Secrets Engine).
path "database/creds/team_b_mssql" {
  capabilities = ["read"]
}
