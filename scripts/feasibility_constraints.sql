-- Evidence for docs/constraint-feasibility.md. Disposable sandbox only.
-- Run with sqlcmd -b first on sql2 with -d RemoteDb, then on sql1 with -d HostDb.
-- Set FK_PASSWORD in the sqlcmd environment to the same throwaway value both times.
-- Each run rebuilds the fk_ schemas. A failed expectation stops the script.
:on error exit
SET NOCOUNT ON;
SET XACT_ABORT ON;
SET QUOTED_IDENTIFIER ON;
SET ANSI_NULLS ON;
IF DB_NAME() NOT IN (N'RemoteDb', N'HostDb')
  THROW 51100, 'Connect to RemoteDb on sql2 or HostDb on sql1', 1;
IF DB_NAME() = N'RemoteDb' AND OBJECT_ID(N'dbo.reflection_probe', N'U') IS NULL
  THROW 51101, 'Expected the seeded remote sandbox', 1;

-- Both databases: drop only what an earlier run created.
DECLARE @sql nvarchar(max) = N'';
SELECT @sql += N'ALTER TABLE ' + QUOTENAME(SCHEMA_NAME(schema_id)) + N'.'
  + QUOTENAME(OBJECT_NAME(parent_object_id)) + N' DROP CONSTRAINT ' + QUOTENAME(name) + N';'
FROM sys.foreign_keys WHERE SCHEMA_NAME(schema_id) IN (N'fk_a', N'fk_b');
SELECT @sql += N'DROP TABLE ' + QUOTENAME(SCHEMA_NAME(schema_id)) + N'.' + QUOTENAME(name) + N';'
FROM sys.tables WHERE SCHEMA_NAME(schema_id) IN (N'fk_a', N'fk_b');
EXEC(@sql);
IF SCHEMA_ID(N'fk_a') IS NULL EXEC(N'CREATE SCHEMA fk_a AUTHORIZATION dbo');
IF SCHEMA_ID(N'fk_b') IS NULL EXEC(N'CREATE SCHEMA fk_b AUTHORIZATION dbo');

-- Expected values, compared with sys.* on sql2 and with linked results on sql1.
-- ref_tab and ref_col are the true target. linked is what the views resolve to.
CREATE TABLE #expected_pairs (fk nvarchar(300), position int, tab nvarchar(300), col sysname,
  ref_tab nvarchar(300), ref_col sysname, linked nvarchar(400) NULL);
INSERT #expected_pairs VALUES
  (N'fk_a.FK_clash', 1, N'fk_a.child_clash', N'x', N'fk_a.parent_ix', N'code2', N'fk_a.decoy.wrong'),
  (N'fk_a.FK_cross', 1, N'fk_a.child_cross', N'x', N'fk_b.parent_uq', N'd', N'fk_b.parent_uq.d'),
  (N'fk_a.FK_cross', 2, N'fk_a.child_cross', N'y', N'fk_b.parent_uq', N'c', N'fk_b.parent_uq.c'),
  (N'fk_a.FK_default', 1, N'fk_a.child_default', N'x', N'fk_b.parent_uq', N'id', N'fk_b.parent_uq.id'),
  (N'fk_a.FK_disabled', 1, N'fk_a.child_off', N'y', N'fk_a.node', N'id', N'fk_a.node.id'),
  (N'fk_a.FK_dup', 1, N'fk_a.child_same', N'x', N'fk_a.parent_pk', N'a', N'fk_a.parent_pk.a'),
  (N'fk_a.FK_dup', 2, N'fk_a.child_same', N'y', N'fk_a.parent_pk', N'b', N'fk_a.parent_pk.b'),
  (N'fk_a.FK_index', 1, N'fk_a.child_index', N'x', N'fk_a.parent_ix', N'code', NULL),
  (N'fk_a.FK_reversed', 1, N'fk_a.child_reversed', N'y', N'fk_a.parent_pk', N'a', N'fk_a.parent_pk.a'),
  (N'fk_a.FK_reversed', 2, N'fk_a.child_reversed', N'x', N'fk_a.parent_pk', N'b', N'fk_a.parent_pk.b'),
  (N'fk_a.FK_ring_one', 1, N'fk_a.ring_one', N'other', N'fk_a.ring_two', N'id', N'fk_a.ring_two.id'),
  (N'fk_a.FK_ring_two', 1, N'fk_a.ring_two', N'other', N'fk_a.ring_one', N'id', N'fk_a.ring_one.id'),
  (N'fk_a.FK_self', 1, N'fk_a.node', N'up', N'fk_a.node', N'id', N'fk_a.node.id'),
  (N'fk_a.FK_untrusted', 1, N'fk_a.child_off', N'x', N'fk_a.node', N'id', N'fk_a.node.id'),
  (N'fk_b.FK_dup', 1, N'fk_b.child_dup', N'x', N'fk_b.parent_uq', N'id', N'fk_b.parent_uq.id');

-- Generated primary key names (PK__table__hash) are shortened to PK__ throughout.
CREATE TABLE #expected_rules (fk nvarchar(300), ref_schema sysname, ref_name sysname,
  on_delete varchar(11), on_update varchar(11), is_disabled bit, is_not_trusted bit);
INSERT #expected_rules VALUES
  (N'fk_a.FK_clash', N'fk_a', N'UX_clash', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_cross', N'fk_b', N'UQ_parent', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_default', N'fk_b', N'PK__', 'SET DEFAULT', 'NO ACTION', 0, 0),
  (N'fk_a.FK_disabled', N'fk_a', N'PK_node', 'NO ACTION', 'NO ACTION', 1, 1),
  (N'fk_a.FK_dup', N'fk_a', N'PK_parent', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_index', N'fk_a', N'UX_plain', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_reversed', N'fk_a', N'PK_parent', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_ring_one', N'fk_a', N'PK__', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_ring_two', N'fk_a', N'PK__', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_self', N'fk_a', N'PK_node', 'NO ACTION', 'NO ACTION', 0, 0),
  (N'fk_a.FK_untrusted', N'fk_a', N'PK_node', 'NO ACTION', 'NO ACTION', 0, 1),
  (N'fk_b.FK_dup', N'fk_b', N'PK__', 'CASCADE', 'SET NULL', 0, 0);

-- Every primary key and unique constraint, with its columns in key order.
CREATE TABLE #expected_keys (tab nvarchar(300), kind varchar(11), con nvarchar(300), position int, col sysname);
INSERT #expected_keys VALUES
  (N'fk_a.parent_pk', 'PRIMARY KEY', N'PK_parent', 1, N'a'),
  (N'fk_a.parent_pk', 'PRIMARY KEY', N'PK_parent', 2, N'b'),
  (N'fk_b.parent_uq', 'PRIMARY KEY', N'PK__', 1, N'id'),
  (N'fk_b.parent_uq', 'UNIQUE', N'UQ_parent', 1, N'd'),
  (N'fk_b.parent_uq', 'UNIQUE', N'UQ_parent', 2, N'c'),
  (N'fk_a.parent_ix', 'PRIMARY KEY', N'PK__', 1, N'id'),
  (N'fk_a.decoy', 'PRIMARY KEY', N'PK__', 1, N'id'),
  (N'fk_a.decoy', 'UNIQUE', N'UX_clash', 1, N'wrong'),
  (N'fk_a.node', 'PRIMARY KEY', N'PK_node', 1, N'id'),
  (N'fk_a.ring_one', 'PRIMARY KEY', N'PK__', 1, N'id'),
  (N'fk_a.ring_two', 'PRIMARY KEY', N'PK__', 1, N'id'),
  (N'fk_a.indexed', 'PRIMARY KEY', N'PK_indexed', 1, N'id'),
  (N'fk_a.indexed', 'UNIQUE', N'UQ_indexed', 1, N'u2'),
  (N'fk_a.indexed', 'UNIQUE', N'UQ_indexed', 2, N'u1'),
  (N'fk_a.indexed', 'UNIQUE', N'UQ_disabled', 1, N'v'),
  (N'fk_a.indexed', 'UNIQUE', N'UQ_disabled', 2, N'id');
GO

-- ===== RemoteDb on sql2 =====
IF DB_NAME() <> N'RemoteDb' SET NOEXEC ON;
GO
CREATE TABLE fk_a.parent_pk (
  a int NOT NULL, b int NOT NULL, note int NULL,
  CONSTRAINT PK_parent PRIMARY KEY (a, b));
CREATE TABLE fk_b.parent_uq (
  id int NOT NULL PRIMARY KEY, c int NOT NULL, d int NOT NULL,
  CONSTRAINT UQ_parent UNIQUE (d, c));
CREATE TABLE fk_a.parent_ix (
  id int NOT NULL PRIMARY KEY, code int NOT NULL, code2 int NOT NULL);
CREATE UNIQUE INDEX UX_plain ON fk_a.parent_ix (code);
CREATE UNIQUE INDEX UX_clash ON fk_a.parent_ix (code2);
-- An index name is unique per table, a constraint name per schema, so this is legal.
CREATE TABLE fk_a.decoy (
  id int NOT NULL PRIMARY KEY, wrong int NOT NULL,
  CONSTRAINT UX_clash UNIQUE (wrong));

-- Referencing columns are declared x, y throughout.
CREATE TABLE fk_a.child_same (x int NOT NULL, y int NOT NULL,
  CONSTRAINT FK_dup FOREIGN KEY (x, y) REFERENCES fk_a.parent_pk (a, b));
CREATE TABLE fk_a.child_reversed (x int NOT NULL, y int NOT NULL,
  CONSTRAINT FK_reversed FOREIGN KEY (y, x) REFERENCES fk_a.parent_pk (a, b));
CREATE TABLE fk_a.child_cross (x int NOT NULL, y int NOT NULL,
  CONSTRAINT FK_cross FOREIGN KEY (x, y) REFERENCES fk_b.parent_uq (d, c));
CREATE TABLE fk_a.child_index (x int NOT NULL,
  CONSTRAINT FK_index FOREIGN KEY (x) REFERENCES fk_a.parent_ix (code));
CREATE TABLE fk_a.child_clash (x int NOT NULL,
  CONSTRAINT FK_clash FOREIGN KEY (x) REFERENCES fk_a.parent_ix (code2));
CREATE TABLE fk_b.child_dup (x int NULL,
  CONSTRAINT FK_dup FOREIGN KEY (x) REFERENCES fk_b.parent_uq (id)
    ON DELETE CASCADE ON UPDATE SET NULL);
CREATE TABLE fk_a.child_default (x int NOT NULL DEFAULT 0,
  CONSTRAINT FK_default FOREIGN KEY (x) REFERENCES fk_b.parent_uq (id)
    ON DELETE SET DEFAULT);
CREATE TABLE fk_a.node (
  id int NOT NULL CONSTRAINT PK_node PRIMARY KEY, up int NULL,
  CONSTRAINT FK_self FOREIGN KEY (up) REFERENCES fk_a.node (id));
CREATE TABLE fk_a.ring_one (id int NOT NULL PRIMARY KEY, other int NULL);
CREATE TABLE fk_a.ring_two (id int NOT NULL PRIMARY KEY, other int NULL,
  CONSTRAINT FK_ring_two FOREIGN KEY (other) REFERENCES fk_a.ring_one (id));
ALTER TABLE fk_a.ring_one ADD
  CONSTRAINT FK_ring_one FOREIGN KEY (other) REFERENCES fk_a.ring_two (id);
CREATE TABLE fk_a.child_off (x int NOT NULL, y int NOT NULL);
ALTER TABLE fk_a.child_off WITH NOCHECK ADD
  CONSTRAINT FK_untrusted FOREIGN KEY (x) REFERENCES fk_a.node (id),
  CONSTRAINT FK_disabled FOREIGN KEY (y) REFERENCES fk_a.node (id);
ALTER TABLE fk_a.child_off NOCHECK CONSTRAINT FK_disabled;

CREATE TABLE fk_a.indexed (
  id int NOT NULL, u1 int NOT NULL, u2 int NOT NULL, v int NOT NULL, w int NULL,
  CONSTRAINT PK_indexed PRIMARY KEY (id),
  CONSTRAINT UQ_indexed UNIQUE (u2 DESC, u1),
  CONSTRAINT UQ_disabled UNIQUE (v, id));
ALTER INDEX UQ_disabled ON fk_a.indexed DISABLE;
CREATE UNIQUE INDEX IX_unique ON fk_a.indexed (v);
CREATE INDEX IX_composite ON fk_a.indexed (u1, v DESC) INCLUDE (w);
CREATE UNIQUE INDEX IX_filtered ON fk_a.indexed (w) WHERE w IS NOT NULL;
CREATE TABLE fk_a.bare (id int NULL);
GO

-- Can a referenced column list be ordered differently from its key? Try every
-- order of three columns, for each kind of key, with and without NOCHECK.
CREATE TABLE fk_a.trial_parent (a int NOT NULL, b int NOT NULL, c int NOT NULL);
CREATE TABLE fk_a.trial_child (x int NOT NULL, y int NOT NULL, z int NOT NULL);
DECLARE @orders TABLE (cols char(5));
INSERT @orders VALUES ('a,b,c'), ('a,c,b'), ('b,a,c'), ('b,c,a'), ('c,a,b'), ('c,b,a');
CREATE TABLE #trials (kind varchar(12), mode varchar(7), same bit, outcome varchar(20));
DECLARE @kind varchar(12), @mode varchar(7), @key char(5), @ref char(5),
  @outcome varchar(20), @sql nvarchar(max);
DECLARE trials CURSOR LOCAL STATIC FOR
  SELECT k.kind, m.mode, o.cols, r.cols
  FROM (VALUES ('PRIMARY KEY'), ('UNIQUE'), ('INDEX')) AS k(kind)
  CROSS JOIN (VALUES ('CHECK'), ('NOCHECK')) AS m(mode) CROSS JOIN @orders o CROSS JOIN @orders r;
OPEN trials;
FETCH NEXT FROM trials INTO @kind, @mode, @key, @ref;
WHILE @@FETCH_STATUS = 0
BEGIN
  SET @sql = CASE WHEN @kind = 'INDEX'
    THEN N'CREATE UNIQUE INDEX K_trial ON fk_a.trial_parent (' + @key + N')'
    ELSE N'ALTER TABLE fk_a.trial_parent ADD CONSTRAINT K_trial ' + @kind + N' (' + @key + N')' END;
  EXEC(@sql);
  SET @sql = N'ALTER TABLE fk_a.trial_child WITH ' + @mode
    + N' ADD CONSTRAINT FK_trial FOREIGN KEY (z, x, y) REFERENCES fk_a.trial_parent (' + @ref + N')';
  BEGIN TRY
    EXEC(@sql);
    SET @outcome = 'accepted, in step';
    IF EXISTS (SELECT 1 FROM sys.foreign_keys f
        JOIN sys.foreign_key_columns k ON k.constraint_object_id = f.object_id
        JOIN sys.index_columns i ON i.object_id = f.referenced_object_id
          AND i.index_id = f.key_index_id AND i.column_id = k.referenced_column_id
        WHERE f.object_id = OBJECT_ID(N'fk_a.FK_trial') AND i.key_ordinal <> k.constraint_column_id)
      SET @outcome = 'accepted, mispaired';
    ALTER TABLE fk_a.trial_child DROP CONSTRAINT FK_trial;
  END TRY
  BEGIN CATCH
    -- 1776 reports the missing candidate key, followed by the generic 1750.
    IF ERROR_NUMBER() NOT IN (1776, 1750) THROW;
    SET @outcome = 'rejected';
  END CATCH;
  INSERT #trials VALUES (@kind, @mode, CASE WHEN @key = @ref THEN 1 ELSE 0 END, @outcome);
  IF @kind = 'INDEX' DROP INDEX K_trial ON fk_a.trial_parent;
  ELSE ALTER TABLE fk_a.trial_parent DROP CONSTRAINT K_trial;
  FETCH NEXT FROM trials INTO @kind, @mode, @key, @ref;
END;
DROP TABLE fk_a.trial_child, fk_a.trial_parent;
SELECT kind, mode, same, outcome, COUNT(*) AS trials
FROM #trials GROUP BY kind, mode, same, outcome ORDER BY kind, mode, same;
IF 216 <> (SELECT COUNT(*) FROM #trials)
   OR EXISTS (SELECT 1 FROM #trials
      WHERE outcome <> CASE same WHEN 1 THEN 'accepted, in step' ELSE 'rejected' END)
  THROW 51102, 'A referenced column order differed from its key order', 1;
GO

-- One login per visibility case. The password is replaced on every run.
DECLARE @login sysname, @sql nvarchar(max);
DECLARE logins CURSOR LOCAL FAST_FORWARD FOR SELECT name FROM (VALUES
  (N'fk_select'), (N'fk_definer'), (N'fk_child'), (N'fk_parent'),
  (N'fk_column'), (N'fk_denydef'), (N'fk_none')) AS v(name);
OPEN logins;
FETCH NEXT FROM logins INTO @login;
WHILE @@FETCH_STATUS = 0
BEGIN
  SET @sql = CASE WHEN SUSER_ID(@login) IS NULL THEN N'CREATE' ELSE N'ALTER' END
    + N' LOGIN ' + QUOTENAME(@login) + N' WITH PASSWORD = ' + QUOTENAME(N'$(FK_PASSWORD)', '''');
  EXEC(@sql);
  IF USER_ID(@login) IS NULL
  BEGIN
    SET @sql = N'CREATE USER ' + QUOTENAME(@login) + N' FOR LOGIN ' + QUOTENAME(@login);
    EXEC(@sql);
  END;
  FETCH NEXT FROM logins INTO @login;
END;
GRANT SELECT ON SCHEMA::fk_a TO fk_select, fk_definer, fk_denydef;
GRANT SELECT ON SCHEMA::fk_b TO fk_select, fk_definer, fk_denydef;
GRANT VIEW DEFINITION ON SCHEMA::fk_a TO fk_definer;
GRANT VIEW DEFINITION ON SCHEMA::fk_b TO fk_definer;
DENY VIEW DEFINITION ON SCHEMA::fk_a TO fk_denydef;
DENY VIEW DEFINITION ON SCHEMA::fk_b TO fk_denydef;
GRANT SELECT ON fk_a.child_same TO fk_child;
GRANT SELECT ON fk_a.child_cross TO fk_child;
GRANT SELECT ON fk_a.child_index TO fk_child;
GRANT SELECT ON fk_a.parent_pk TO fk_parent;
GRANT SELECT ON fk_a.child_same (x) TO fk_column;
GRANT SELECT ON fk_a.parent_pk (note) TO fk_column;
GRANT SELECT ON fk_a.indexed (w) TO fk_column;
GO

-- Oracle: the catalog's own column pairs, read directly on sql2.
SELECT s.name + N'.' + f.name AS fk, k.constraint_column_id AS position,
  ps.name + N'.' + p.name AS tab, pc.name AS col,
  rs.name + N'.' + r.name AS ref_tab, rc.name AS ref_col, rs.name AS ref_schema,
  CASE WHEN i.name LIKE N'PK[_][_]%' THEN N'PK__' ELSE i.name END AS ref_name,
  REPLACE(f.delete_referential_action_desc, '_', ' ') COLLATE DATABASE_DEFAULT AS on_delete,
  REPLACE(f.update_referential_action_desc, '_', ' ') COLLATE DATABASE_DEFAULT AS on_update,
  f.is_disabled, f.is_not_trusted
INTO #oracle
FROM sys.foreign_keys f
JOIN sys.schemas s ON s.schema_id = f.schema_id
JOIN sys.foreign_key_columns k ON k.constraint_object_id = f.object_id
JOIN sys.tables p ON p.object_id = k.parent_object_id
JOIN sys.schemas ps ON ps.schema_id = p.schema_id
JOIN sys.columns pc ON pc.object_id = k.parent_object_id AND pc.column_id = k.parent_column_id
JOIN sys.tables r ON r.object_id = k.referenced_object_id
JOIN sys.schemas rs ON rs.schema_id = r.schema_id
JOIN sys.columns rc ON rc.object_id = k.referenced_object_id AND rc.column_id = k.referenced_column_id
JOIN sys.indexes i ON i.object_id = f.referenced_object_id AND i.index_id = f.key_index_id
WHERE s.name IN (N'fk_a', N'fk_b');
SELECT CONVERT(varchar(18), fk) AS fk, position, CONVERT(varchar(24), tab + N'.' + col) AS referencing,
  CONVERT(varchar(22), ref_tab + N'.' + ref_col) AS referenced, CONVERT(varchar(10), ref_name) AS ref_name,
  CONVERT(varchar(11), on_delete) AS on_delete, CONVERT(varchar(11), on_update) AS on_update,
  is_disabled, is_not_trusted
FROM #oracle ORDER BY fk, position;

SELECT s.name + N'.' + t.name AS tab, i.name, i.is_unique, i.is_primary_key,
  i.is_unique_constraint, i.has_filter, i.is_disabled, c.key_ordinal,
  COL_NAME(c.object_id, c.column_id) AS col, c.is_descending_key, c.is_included_column
INTO #oracle_indexes
FROM sys.indexes i JOIN sys.index_columns c ON c.object_id = i.object_id AND c.index_id = i.index_id
JOIN sys.tables t ON t.object_id = i.object_id JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name IN (N'fk_a', N'fk_b');
SELECT CONVERT(varchar(14), name) AS index_name, is_unique, is_primary_key, is_unique_constraint,
  has_filter, is_disabled, key_ordinal, CONVERT(varchar(4), col) AS col,
  is_descending_key, is_included_column
FROM #oracle_indexes WHERE tab = N'fk_a.indexed' ORDER BY name, is_included_column, key_ordinal;

IF EXISTS (SELECT fk, position, tab, col, ref_tab, ref_col FROM #oracle
           EXCEPT SELECT fk, position, tab, col, ref_tab, ref_col FROM #expected_pairs)
   OR EXISTS (SELECT fk, position, tab, col, ref_tab, ref_col FROM #expected_pairs
              EXCEPT SELECT fk, position, tab, col, ref_tab, ref_col FROM #oracle)
  THROW 51103, 'Catalog foreign key pairs differ from the expected values', 1;

IF EXISTS (SELECT fk, ref_schema, ref_name, on_delete, on_update, is_disabled, is_not_trusted FROM #oracle
           EXCEPT SELECT * FROM #expected_rules)
   OR EXISTS (SELECT * FROM #expected_rules
              EXCEPT SELECT fk, ref_schema, ref_name, on_delete, on_update, is_disabled, is_not_trusted FROM #oracle)
  THROW 51104, 'Catalog foreign key rules differ from the expected values', 1;

SELECT tab, CASE is_primary_key WHEN 1 THEN 'PRIMARY KEY' ELSE 'UNIQUE' END AS kind,
  CASE WHEN name LIKE N'PK[_][_]%' THEN N'PK__' ELSE name END AS con, key_ordinal AS position, col
INTO #oracle_keys FROM #oracle_indexes WHERE is_primary_key = 1 OR is_unique_constraint = 1;
IF EXISTS (SELECT * FROM #oracle_keys EXCEPT SELECT * FROM #expected_keys)
   OR EXISTS (SELECT * FROM #expected_keys EXCEPT SELECT * FROM #oracle_keys)
  THROW 51105, 'Catalog key columns differ from the expected values', 1;

-- The properties that INFORMATION_SCHEMA loses.
DECLARE @indexes TABLE (name sysname, is_unique bit, has_filter bit, is_disabled bit,
  position int, col sysname, descending bit, included bit);
INSERT @indexes VALUES
  (N'PK_indexed', 1, 0, 0, 1, N'id', 0, 0),
  (N'UQ_indexed', 1, 0, 0, 1, N'u2', 1, 0), (N'UQ_indexed', 1, 0, 0, 2, N'u1', 0, 0),
  (N'UQ_disabled', 1, 0, 1, 1, N'v', 0, 0), (N'UQ_disabled', 1, 0, 1, 2, N'id', 0, 0),
  (N'IX_unique', 1, 0, 0, 1, N'v', 0, 0),
  (N'IX_composite', 0, 0, 0, 1, N'u1', 0, 0), (N'IX_composite', 0, 0, 0, 2, N'v', 1, 0),
  (N'IX_composite', 0, 0, 0, 0, N'w', 0, 1), (N'IX_filtered', 1, 1, 0, 1, N'w', 0, 0);
IF EXISTS (SELECT name, is_unique, has_filter, is_disabled, key_ordinal, col, is_descending_key,
             is_included_column FROM #oracle_indexes WHERE tab = N'fk_a.indexed'
           EXCEPT SELECT * FROM @indexes)
   OR EXISTS (SELECT * FROM @indexes
              EXCEPT SELECT name, is_unique, has_filter, is_disabled, key_ordinal, col, is_descending_key,
                is_included_column FROM #oracle_indexes WHERE tab = N'fk_a.indexed')
  THROW 51106, 'Catalog index properties differ from the expected values', 1;
PRINT 'Remote catalog matches.';
GO
SET NOEXEC OFF;
GO

-- ===== HostDb on sql1 =====
IF DB_NAME() <> N'HostDb' SET NOEXEC ON;
GO
-- Same names, different keys. No host row may appear in the linked results.
CREATE TABLE fk_a.parent_pk (host_key int NOT NULL CONSTRAINT PK_parent PRIMARY KEY);
CREATE TABLE fk_a.child_same (host_ref int NOT NULL,
  CONSTRAINT FK_dup FOREIGN KEY (host_ref) REFERENCES fk_a.parent_pk (host_key));
CREATE TABLE fk_a.indexed (host_u int NOT NULL CONSTRAINT UQ_host UNIQUE);

DECLARE @servers TABLE (name sysname, remote_login sysname);
INSERT @servers VALUES
  (N'LS_FK_SELECT', N'fk_select'), (N'LS_FK_DEFINER', N'fk_definer'),
  (N'LS_FK_CHILD', N'fk_child'), (N'LS_FK_PARENT', N'fk_parent'),
  (N'LS_FK_COLUMN', N'fk_column'), (N'LS_FK_DENYDEF', N'fk_denydef'),
  (N'LS_FK_NONE', N'fk_none');

CREATE TABLE #tables (ls sysname, tab nvarchar(300));
CREATE TABLE #constraints (ls sysname, tab nvarchar(300), con nvarchar(300), kind varchar(11));
CREATE TABLE #keys (ls sysname, con nvarchar(300), tab nvarchar(300), position int, col sysname NULL);
CREATE TABLE #refs (ls sysname, fk nvarchar(300), ref_schema sysname NULL, ref_name sysname NULL,
  on_update varchar(11), on_delete varchar(11));

DECLARE @ls sysname, @login sysname, @is nvarchar(300), @sql nvarchar(max);
DECLARE linked CURSOR LOCAL FAST_FORWARD FOR SELECT name, remote_login FROM @servers;
OPEN linked;
FETCH NEXT FROM linked INTO @ls, @login;
WHILE @@FETCH_STATUS = 0
BEGIN
  IF NOT EXISTS (SELECT 1 FROM sys.servers WHERE name = @ls)
    EXEC master.dbo.sp_addlinkedserver @server = @ls, @srvproduct = N'',
      @provider = N'MSOLEDBSQL', @datasrc = N'sql2';
  EXEC master.dbo.sp_addlinkedsrvlogin @rmtsrvname = @ls, @useself = N'False',
    @locallogin = NULL, @rmtuser = @login, @rmtpassword = N'$(FK_PASSWORD)';

  SET @is = QUOTENAME(@ls) + N'.[RemoteDb].[INFORMATION_SCHEMA].';
  SET @sql = REPLACE(N'
INSERT #tables SELECT @ls, TABLE_SCHEMA + N''.'' + TABLE_NAME FROM ~[TABLES]
WHERE TABLE_SCHEMA IN (N''fk_a'', N''fk_b'');
INSERT #constraints SELECT @ls, TABLE_SCHEMA + N''.'' + TABLE_NAME,
  CONSTRAINT_SCHEMA + N''.'' + CONSTRAINT_NAME, CONSTRAINT_TYPE
FROM ~[TABLE_CONSTRAINTS] WHERE CONSTRAINT_SCHEMA IN (N''fk_a'', N''fk_b'');
INSERT #keys SELECT @ls, CONSTRAINT_SCHEMA + N''.'' + CONSTRAINT_NAME, TABLE_SCHEMA + N''.'' + TABLE_NAME,
  ORDINAL_POSITION, COLUMN_NAME
FROM ~[KEY_COLUMN_USAGE] WHERE CONSTRAINT_SCHEMA IN (N''fk_a'', N''fk_b'');
INSERT #refs SELECT @ls, CONSTRAINT_SCHEMA + N''.'' + CONSTRAINT_NAME, UNIQUE_CONSTRAINT_SCHEMA,
  UNIQUE_CONSTRAINT_NAME, UPDATE_RULE, DELETE_RULE
FROM ~[REFERENTIAL_CONSTRAINTS] WHERE CONSTRAINT_SCHEMA IN (N''fk_a'', N''fk_b'');', N'~', @is);
  EXEC sys.sp_executesql @sql, N'@ls sysname', @ls = @ls;
  FETCH NEXT FROM linked INTO @ls, @login;
END;

-- The candidate mapping: find the referenced key by name, pair by ORDINAL_POSITION.
SELECT r.ls, r.fk, c.position, c.tab + N'.' + c.col AS referencing,
  p.tab + N'.' + p.col AS referenced
INTO #pairs
FROM #refs r
JOIN #keys c ON c.ls = r.ls AND c.con = r.fk
LEFT JOIN #keys p ON p.ls = r.ls AND p.con = r.ref_schema + N'.' + r.ref_name
  AND p.position = c.position;

SELECT CONVERT(varchar(14), ls) AS ls, CONVERT(varchar(18), fk) AS fk, position,
  CONVERT(varchar(24), referencing) AS referencing, CONVERT(varchar(22), referenced) AS referenced
FROM #pairs ORDER BY ls, fk, position;
SELECT CONVERT(varchar(14), ls) AS ls, CONVERT(varchar(18), fk) AS fk,
  CONVERT(varchar(10), ref_schema) AS ref_schema, CONVERT(varchar(32), ref_name) AS ref_name,
  on_delete, on_update
FROM #refs ORDER BY ls, fk;
SELECT s.name AS ls,
  (SELECT COUNT(*) FROM #tables t WHERE t.ls = s.name) AS tables,
  (SELECT COUNT(*) FROM #constraints c WHERE c.ls = s.name AND c.kind = 'FOREIGN KEY') AS fks,
  (SELECT COUNT(*) FROM #constraints c WHERE c.ls = s.name AND c.kind = 'UNIQUE') AS uniques,
  (SELECT COUNT(*) FROM #keys k WHERE k.ls = s.name) AS key_columns
INTO #counts FROM @servers s;
SELECT CONVERT(varchar(14), ls) AS ls, tables, fks, uniques, key_columns FROM #counts ORDER BY ls;
SELECT k.ls, k.tab, c.kind,
  CASE WHEN PARSENAME(k.con, 1) LIKE N'PK[_][_]%' THEN N'PK__' ELSE PARSENAME(k.con, 1) END AS con,
  k.position, k.col
INTO #linked_keys
FROM #keys k JOIN #constraints c ON c.ls = k.ls AND c.con = k.con AND c.tab = k.tab
WHERE c.kind IN ('PRIMARY KEY', 'UNIQUE');
SELECT CONVERT(varchar(14), ls) AS ls, CONVERT(varchar(16), tab) AS tab, kind,
  CONVERT(varchar(12), con) AS con, position, CONVERT(varchar(6), col) AS col
FROM #linked_keys ORDER BY ls, tab, kind, con, position;

-- The tables each login should see. The other two logins should see none.
CREATE TABLE #visible (ls sysname, tab nvarchar(300));
INSERT #visible SELECT v.ls, t.tab
FROM (VALUES (N'LS_FK_SELECT'), (N'LS_FK_DEFINER')) AS v(ls)
CROSS JOIN (VALUES
  (N'fk_a.parent_pk'), (N'fk_b.parent_uq'), (N'fk_a.parent_ix'), (N'fk_a.decoy'),
  (N'fk_a.child_same'), (N'fk_a.child_reversed'), (N'fk_a.child_cross'), (N'fk_a.child_index'),
  (N'fk_a.child_clash'), (N'fk_b.child_dup'), (N'fk_a.child_default'), (N'fk_a.node'),
  (N'fk_a.ring_one'), (N'fk_a.ring_two'), (N'fk_a.child_off'), (N'fk_a.indexed'),
  (N'fk_a.bare')) AS t(tab);
INSERT #visible VALUES
  (N'LS_FK_CHILD', N'fk_a.child_same'), (N'LS_FK_CHILD', N'fk_a.child_cross'),
  (N'LS_FK_CHILD', N'fk_a.child_index'), (N'LS_FK_PARENT', N'fk_a.parent_pk'),
  (N'LS_FK_COLUMN', N'fk_a.child_same'), (N'LS_FK_COLUMN', N'fk_a.parent_pk'),
  (N'LS_FK_COLUMN', N'fk_a.indexed');
IF EXISTS (SELECT * FROM #tables EXCEPT SELECT * FROM #visible)
   OR EXISTS (SELECT * FROM #visible EXCEPT SELECT * FROM #tables)
  THROW 51109, 'Visible linked tables differ from the expected values', 1;

-- For every login, a visible table shows all its keys. An invisible referenced
-- table leaves the foreign key and its rules, with a NULL target.
SELECT v.ls, e.fk, e.position, e.tab + N'.' + e.col AS referencing,
  CASE WHEN r.tab IS NOT NULL THEN e.linked END AS referenced
INTO #want_pairs
FROM #expected_pairs e JOIN #visible v ON v.tab = e.tab
LEFT JOIN #visible r ON r.ls = v.ls AND r.tab = e.ref_tab;
IF EXISTS (SELECT * FROM #pairs EXCEPT SELECT * FROM #want_pairs)
   OR EXISTS (SELECT * FROM #want_pairs EXCEPT SELECT * FROM #pairs)
  THROW 51110, 'Linked foreign key pairs differ from the expected values', 1;

SELECT v.ls, e.fk, CASE WHEN r.tab IS NOT NULL THEN e.ref_schema END AS ref_schema,
  CASE WHEN r.tab IS NOT NULL THEN e.ref_name END AS ref_name, e.on_delete, e.on_update
INTO #want_refs
FROM #expected_rules e JOIN #expected_pairs p ON p.fk = e.fk AND p.position = 1
JOIN #visible v ON v.tab = p.tab
LEFT JOIN #visible r ON r.ls = v.ls AND r.tab = p.ref_tab;
SELECT ls, fk, ref_schema, CASE WHEN ref_name LIKE N'PK[_][_]%' THEN N'PK__' ELSE ref_name END AS ref_name,
  on_delete, on_update
INTO #linked_refs FROM #refs;
IF EXISTS (SELECT * FROM #linked_refs EXCEPT SELECT * FROM #want_refs)
   OR EXISTS (SELECT * FROM #want_refs EXCEPT SELECT * FROM #linked_refs)
  THROW 51115, 'Linked referenced keys or rules differ from the expected values', 1;

IF EXISTS (SELECT * FROM #linked_keys
           EXCEPT SELECT v.ls, e.* FROM #expected_keys e JOIN #visible v ON v.tab = e.tab)
   OR EXISTS (SELECT v.ls, e.* FROM #expected_keys e JOIN #visible v ON v.tab = e.tab
              EXCEPT SELECT * FROM #linked_keys)
  THROW 51116, 'Linked key columns differ from the expected values', 1;

IF 7 <> (SELECT COUNT(*) FROM #counts c JOIN (VALUES
    (N'LS_FK_SELECT', 17, 12, 4, 31), (N'LS_FK_DEFINER', 17, 12, 4, 31), (N'LS_FK_CHILD', 3, 3, 0, 5),
    (N'LS_FK_PARENT', 1, 0, 0, 2), (N'LS_FK_COLUMN', 3, 1, 2, 9), (N'LS_FK_DENYDEF', 0, 0, 0, 0),
    (N'LS_FK_NONE', 0, 0, 0, 0)) AS e(ls, tables, fks, uniques, key_columns)
    ON e.ls = c.ls AND e.tables = c.tables AND e.fks = c.fks AND e.uniques = c.uniques
      AND e.key_columns = c.key_columns)
  THROW 51111, 'Linked visibility differs from the recorded evidence', 1;

-- An invisible referenced table leaves the foreign key visible with a NULL key name.
IF 3 <> (SELECT COUNT(*) FROM #refs WHERE ls = N'LS_FK_CHILD' AND ref_schema IS NULL AND ref_name IS NULL)
   OR EXISTS (SELECT 1 FROM #refs WHERE ls <> N'LS_FK_CHILD' AND ref_name IS NULL)
  THROW 51112, 'Unexpected NULL referenced keys', 1;

IF EXISTS (SELECT 1 FROM #constraints WHERE con LIKE N'fk[_]a.IX[_]%' OR con = N'fk_a.UX_plain')
   OR EXISTS (SELECT 1 FROM #keys WHERE con LIKE N'fk[_]a.IX[_]%' OR con = N'fk_a.UX_plain')
   OR 2 <> (SELECT COUNT(*) FROM #constraints
            WHERE ls = N'LS_FK_SELECT' AND tab = N'fk_a.indexed' AND kind = 'UNIQUE')
  THROW 51113, 'A plain index appeared as a constraint, or a unique constraint is missing', 1;

IF EXISTS (SELECT 1 FROM #keys WHERE col LIKE N'host%')
  THROW 51114, 'A host key appeared in linked metadata', 1;
PRINT 'Linked constraint evidence matches.';
GO
SET NOEXEC OFF;
GO
