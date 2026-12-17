IF DB_ID('RemoteDb') IS NULL
BEGIN
  CREATE DATABASE [RemoteDb];
END
GO

USE [RemoteDb];
GO

IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'example_table' AND schema_id = SCHEMA_ID('dbo'))
BEGIN
  CREATE TABLE [dbo].[example_table] (
    [id] INT NOT NULL,
    [name] NVARCHAR(50) NULL
  );
END
GO

IF OBJECT_ID(N'dbo.example_view', N'V') IS NULL
BEGIN
  EXEC(N'CREATE VIEW dbo.example_view AS SELECT id, name FROM dbo.example_table;');
END
GO

IF SCHEMA_ID(N'archive') IS NULL
  EXEC(N'CREATE SCHEMA archive AUTHORIZATION dbo;');
GO

IF OBJECT_ID(N'dbo.reflection_probe', N'U') IS NULL
BEGIN
  CREATE TABLE dbo.reflection_probe (
    id INT NOT NULL,
    tenant_id INT NOT NULL,
    remote_marker INT NOT NULL,
    CONSTRAINT PK_reflection_probe PRIMARY KEY (tenant_id, id)
  );
END
GO

IF OBJECT_ID(N'archive.reflection_probe', N'U') IS NULL
BEGIN
  CREATE TABLE archive.reflection_probe (
    id INT NOT NULL PRIMARY KEY,
    archive_marker INT NOT NULL
  );
END
GO

IF OBJECT_ID(N'dbo.reflection_probe_view', N'V') IS NULL
  EXEC(N'CREATE VIEW dbo.reflection_probe_view AS
         SELECT tenant_id, id, remote_marker FROM dbo.reflection_probe;');
GO

IF NOT EXISTS (SELECT 1 FROM sys.sql_logins WHERE name = 'readonly_user')
BEGIN
  CREATE LOGIN [readonly_user] WITH PASSWORD = 'ReadOnly(!)Pass123';
END
GO

IF NOT EXISTS (SELECT 1 FROM sys.database_principals WHERE name = 'readonly_user')
BEGIN
  CREATE USER [readonly_user] FOR LOGIN [readonly_user];
END
GO

GRANT SELECT TO [readonly_user];
GO


