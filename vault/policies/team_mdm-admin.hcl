# Политика человека-администратора секретов команды team_mdm
# (заводит и меняет секреты своей команды, чужие не видит).
path "airflow/data/team_mdm/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/team_mdm/*" {
  capabilities = ["list", "read", "delete"]
}
