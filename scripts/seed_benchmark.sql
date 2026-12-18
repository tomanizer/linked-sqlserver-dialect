-- Only via sqlcmd -b -d RemoteDb inside the disposable sql2 container.
SET NOCOUNT ON;
SET XACT_ABORT ON;
IF DB_NAME() <> N'RemoteDb'
   OR COL_LENGTH(N'dbo.reflection_probe', N'remote_marker') IS NULL
   OR OBJECT_ID(N'archive.reflection_probe', N'U') IS NULL
   THROW 50000, 'Expected the disposable remote fixture', 1;

BEGIN TRANSACTION;
DECLARE @size int = 10, @i int, @owner sysname, @name sysname, @table nvarchar(260);
WHILE @size <= 100
BEGIN
    SET @owner = N'bench_' + CONVERT(nvarchar(3), @size);
    IF SCHEMA_ID(@owner) IS NULL
    BEGIN
        DECLARE @schema_sql nvarchar(200) = N'CREATE SCHEMA ' + QUOTENAME(@owner) + N' AUTHORIZATION dbo';
        EXEC(@schema_sql);
    END;

    SET @i = 1;
    WHILE @i <= @size
    BEGIN
        SET @name = N'item_' + RIGHT(N'000' + CONVERT(nvarchar(3), @i), 3);
        SET @table = QUOTENAME(@owner) + N'.' + QUOTENAME(@name);
        IF OBJECT_ID(@table, N'U') IS NULL
            EXEC(N'CREATE TABLE ' + @table + N' (
                id int NOT NULL, tenant_id int NOT NULL, remote_marker int NULL,
                CONSTRAINT [PK_' + @name + N'] PRIMARY KEY (tenant_id, id))');
        SET @i += 1;
    END;
    SET @size *= 10;
END;
COMMIT;
