CREATE LOGIN [{{name}}] WITH PASSWORD = '{{password}}';
USE [__MSSQL_DB__];
CREATE USER [{{name}}] FOR LOGIN [{{name}}];
ALTER ROLE db_datareader ADD MEMBER [{{name}}];
