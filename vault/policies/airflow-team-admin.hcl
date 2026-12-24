# Одна политика администраторов секретов; права определяет metadata.secret_prefix.
# Навигация UI позволяет видеть имена обеих команд, но значения доступны только свои.
path "airflow/data/{{identity.entity.metadata.secret_prefix}}-*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/{{identity.entity.metadata.secret_prefix}}-*" {
  capabilities = ["list", "read", "delete"]
}
# Чтобы в UI можно было дойти до своей папки.
path "airflow/metadata/" {
  capabilities = ["list"]
}
path "airflow/metadata/prod" {
  capabilities = ["list"]
}
path "airflow/metadata/prod/mdm" {
  capabilities = ["list"]
}
