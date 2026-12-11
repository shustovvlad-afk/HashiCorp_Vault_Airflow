# Политика воркера команды team_mdm: только свои секреты.

# Соединения и переменные Airflow команды (KV v2, mount "airflow").
path "airflow/data/team_mdm/*" {
  capabilities = ["read"]
}

# Временные учётки своей БД (Database Secrets Engine).
path "database/creds/team_mdm_mssql" {
  capabilities = ["read"]
}
