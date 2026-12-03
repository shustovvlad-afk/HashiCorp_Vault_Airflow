# Политика человека-администратора секретов команды team_a
# (заводит и меняет секреты своей команды, чужие не видит).
path "airflow/data/team_a/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/team_a/*" {
  capabilities = ["list", "read", "delete"]
}
