# Политика воркера команды team_a: только свои секреты.

# Соединения и переменные Airflow команды (KV v2, mount "airflow").
path "airflow/data/team_a/*" {
  capabilities = ["read"]
}

# Временные учётки своей БД (Database Secrets Engine).
path "database/creds/team_a_pg" {
  capabilities = ["read"]
}
