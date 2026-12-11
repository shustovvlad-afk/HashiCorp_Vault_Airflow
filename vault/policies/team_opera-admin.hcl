# Политика человека-администратора секретов команды team_opera
# (заводит и меняет секреты своей команды, чужие не видит).
path "airflow/data/team_opera/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/team_opera/*" {
  capabilities = ["list", "read", "delete"]
}
