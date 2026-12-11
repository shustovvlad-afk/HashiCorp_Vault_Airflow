# Политика человека-администратора секретов команды team_b
# (заводит и меняет секреты своей команды, чужие не видит).
path "airflow/data/team_b/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/team_b/*" {
  capabilities = ["list", "read", "delete"]
}
