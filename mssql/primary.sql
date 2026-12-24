DECLARE @ls sysname = 'LS_REMOTE';

IF NOT EXISTS (SELECT 1 FROM sys.servers WHERE name = @ls)
BEGIN
  -- NOTE: Linked server providers can vary by SQL Server/Linux image.
  -- This is the simplest form; if it fails, see README troubleshooting.
  EXEC master.dbo.sp_addlinkedserver
    @server     = @ls,
    @srvproduct = N'',
    @provider   = N'MSOLEDBSQL',
    @datasrc    = N'sql2';
END
GO

-- Map all local logins to the remote readonly login.
EXEC master.dbo.sp_addlinkedsrvlogin
  @rmtsrvname = N'LS_REMOTE',
  @useself = N'False',
  @locallogin = NULL,
  @rmtuser = N'readonly_user',
  @rmtpassword = N'ReadOnly(!)Pass123';
GO

-- The same remote server through a login that is denied key and view metadata.
IF NOT EXISTS (SELECT 1 FROM sys.servers WHERE name = N'LS_DENIED')
BEGIN
  EXEC master.dbo.sp_addlinkedserver
    @server     = N'LS_DENIED',
    @srvproduct = N'',
    @provider   = N'MSOLEDBSQL',
    @datasrc    = N'sql2';
END
GO

EXEC master.dbo.sp_addlinkedsrvlogin
  @rmtsrvname = N'LS_DENIED',
  @useself = N'False',
  @locallogin = NULL,
  @rmtuser = N'denied_user',
  @rmtpassword = N'Denied(!)Pass123';
GO

IF DB_ID(N'HostDb') IS NULL
BEGIN
  CREATE DATABASE [HostDb];
END
GO

USE [HostDb];
GO

IF OBJECT_ID(N'dbo.reflection_probe', N'U') IS NULL
BEGIN
  CREATE TABLE dbo.reflection_probe (
    id INT NOT NULL PRIMARY KEY,
    host_marker INT NOT NULL
  );
END
GO
