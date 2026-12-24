# Одна политика подов задач всех команд; secret_prefix назначает администратор.
# team-mdm: prod/mdm/mdm; team-ai_office: prod/mdm/aioffice.
# Разрешены только именованные секреты своей команды; старые пути не разрешены.
path "airflow/data/{{identity.entity.metadata.secret_prefix}}-*" {
  capabilities = ["read"]
}
