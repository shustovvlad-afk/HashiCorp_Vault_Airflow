# Политика администраторов секретов ВСЕХ команд (люди, метод userpass) — одна на всех.
# Каждый заводит, меняет и удаляет секреты только своей команды: команда берётся из
# metadata.team его сущности (mdm_admin → team-mdm-admin, team=mdm).
path "airflow/data/{{identity.entity.metadata.team}}/*" {
  capabilities = ["create", "read", "update", "delete"]
}
path "airflow/metadata/{{identity.entity.metadata.team}}/*" {
  capabilities = ["list", "read", "delete"]
}
# Чтобы в UI можно было дойти до своей папки.
path "airflow/metadata/" {
  capabilities = ["list"]
}
