-- Run on sql1 after seeding both servers. Check metadata even for empty tables.
USE [HostDb];
GO

IF NOT EXISTS (
  SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
  WHERE TABLE_SCHEMA = N'dbo' AND TABLE_NAME = N'reflection_probe'
    AND COLUMN_NAME = N'host_marker'
)
  THROW 51000, 'Missing local dbo.reflection_probe.host_marker', 1;

IF NOT EXISTS (
  SELECT 1 FROM [LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[COLUMNS]
  WHERE TABLE_SCHEMA = N'dbo' AND TABLE_NAME = N'reflection_probe'
    AND COLUMN_NAME = N'remote_marker'
)
  THROW 51001, 'Missing remote dbo.reflection_probe.remote_marker', 1;

IF NOT EXISTS (
  SELECT 1 FROM [LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[COLUMNS]
  WHERE TABLE_SCHEMA = N'archive' AND TABLE_NAME = N'reflection_probe'
    AND COLUMN_NAME = N'archive_marker'
)
  THROW 51002, 'Missing remote archive.reflection_probe.archive_marker', 1;

IF EXISTS (
  SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
  WHERE TABLE_SCHEMA = N'dbo' AND TABLE_NAME = N'reflection_probe'
    AND COLUMN_NAME IN (N'remote_marker', N'archive_marker')
)
  THROW 51005, 'Local probe contains a remote marker', 1;

IF EXISTS (
  SELECT 1 FROM [LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[COLUMNS]
  WHERE TABLE_NAME = N'reflection_probe'
    AND ((TABLE_SCHEMA = N'dbo' AND COLUMN_NAME IN (N'host_marker', N'archive_marker'))
      OR (TABLE_SCHEMA = N'archive' AND COLUMN_NAME IN (N'host_marker', N'remote_marker')))
)
  THROW 51006, 'Remote probe contains a marker from another probe', 1;

IF NOT EXISTS (
  SELECT 1 FROM [LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[VIEWS]
  WHERE TABLE_SCHEMA = N'dbo' AND TABLE_NAME = N'reflection_probe_view'
)
  THROW 51003, 'Missing remote probe view', 1;

IF 2 <> (
  SELECT COUNT(*) FROM [LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[KEY_COLUMN_USAGE]
  WHERE TABLE_SCHEMA = N'dbo' AND TABLE_NAME = N'reflection_probe'
    AND CONSTRAINT_NAME = N'PK_reflection_probe'
    AND ((ORDINAL_POSITION = 1 AND COLUMN_NAME = N'tenant_id')
      OR (ORDINAL_POSITION = 2 AND COLUMN_NAME = N'id'))
)
  THROW 51004, 'Unexpected remote key order', 1;

SELECT TABLE_CATALOG, TABLE_SCHEMA, COLUMN_NAME
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME = N'reflection_probe' AND TABLE_SCHEMA = N'dbo'
UNION ALL
SELECT TABLE_CATALOG, TABLE_SCHEMA, COLUMN_NAME
FROM [LS_REMOTE].[RemoteDb].[INFORMATION_SCHEMA].[COLUMNS]
WHERE TABLE_NAME = N'reflection_probe' AND TABLE_SCHEMA IN (N'dbo', N'archive')
ORDER BY TABLE_CATALOG, TABLE_SCHEMA, COLUMN_NAME;
GO
