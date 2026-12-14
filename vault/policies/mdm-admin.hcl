# Политика человека-администратора секретов команды mdm:
# заводит, меняет и удаляет секреты airflow/mdm/<сервер>/<база>/<учётка>.
path "airflow/data/mdm/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/mdm/*" {
  capabilities = ["list", "read", "delete"]
}
# Чтобы в UI можно было дойти до своей папки.
path "airflow/metadata/" {
  capabilities = ["list"]
}
