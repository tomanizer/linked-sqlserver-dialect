from __future__ import annotations

import re
import warnings
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.dialects.mssql.pyodbc import MSDialect_pyodbc
from sqlalchemy.engine import Connection
from sqlalchemy.engine.reflection import Inspector, ObjectKind, ObjectScope
from sqlalchemy.exc import DBAPIError, InvalidRequestError, SAWarning
from sqlalchemy.sql import sqltypes


@dataclass(frozen=True)
class LinkedServerConfig:
    linked_server: str
    database: str
    default_schema: str | None = None


def _parse_pk_overrides(value: Any) -> dict[tuple[str | None, str], list[str]]:
    """
    Parse primary key overrides.

    Supported inputs:
    - dict: { "schema.table": ["col1", "col2"], "table": ["id"] }
    - str:  "schema.table=col1,col2;table=id"

    Returns a dict keyed by (schema, table) where schema may be None. Keys keep
    the configured spelling so that lookups can prefer an exact match.
    """
    if value is None:
        return {}

    if isinstance(value, dict):
        items = value.items()
    elif isinstance(value, str):
        items = []
        for part in (p.strip() for p in value.split(";")):
            if not part:
                continue
            if "=" not in part:
                raise ValueError(
                    "pk_overrides must be 'schema.table=col1,col2;table=id' or a dict"
                )
            k, v = part.split("=", 1)
            items.append((k.strip(), [c.strip() for c in v.split(",") if c.strip()]))
    else:
        raise TypeError("pk_overrides must be a dict or str")

    out: dict[tuple[str | None, str], list[str]] = {}
    for raw_key, raw_cols in items:
        if not raw_key:
            continue
        if isinstance(raw_cols, str):
            cols = [c.strip() for c in raw_cols.split(",") if c.strip()]
        else:
            cols = [str(c).strip() for c in raw_cols if str(c).strip()]
        if not cols:
            continue

        if "." in raw_key:
            schema, table = raw_key.split(".", 1)
            schema = schema.strip() or None
            table = table.strip()
        else:
            schema = None
            table = raw_key.strip()

        if not table:
            continue
        out[(schema, table)] = cols
    return out


def _bracket(ident: str) -> str:
    # Keep it extremely simple; for safety, reject weird inputs rather than
    # attempting to escape and accidentally allowing injection.
    if not ident or any(c in ident for c in "[];'\n\r\t"):
        raise ValueError(f"Invalid identifier: {ident!r}")
    return f"[{ident}]"


def _info_schema_4part(cfg: LinkedServerConfig, view: str) -> str:
    # [LinkedServer].[Database].[INFORMATION_SCHEMA].[TABLES]
    return f"{_bracket(cfg.linked_server)}.{_bracket(cfg.database)}.[INFORMATION_SCHEMA].{_bracket(view)}"


def _metadata_permission_denied(error: DBAPIError) -> bool:
    """Match a SQL Server permission diagnostic, never SQLSTATE 42000 alone."""
    import pyodbc

    if error.connection_invalidated or not isinstance(error.orig, pyodbc.ProgrammingError):
        return False
    args = error.orig.args
    if len(args) != 2 or args[0] != "42000" or not isinstance(args[1], str):
        return False
    # A later denial in a diagnostic chain must not hide an earlier error.
    if re.search(r"\[[A-Z0-9]{5}\]", args[1][7:]):
        return False
    # pyodbc includes the native code just before the ODBC function name.
    # Syntax errors share this SQLSTATE and can quote arbitrary object names.
    return re.fullmatch(
        r"\[42000\] \[Microsoft\]\[ODBC Driver \d+ for SQL Server\]\[SQL Server\]"
        r".* \(229\) \((?:SQLExecDirectW|SQLExecute)\)",
        args[1],
    ) is not None


class _OverrideKey(dict):
    """A configured key. An unnamed catalog key would otherwise look the same."""


def _match_override_columns(
    table: str, declared: Sequence[str], columns: Sequence[str]
) -> list[str]:
    """Return the catalog spelling of each declared column, or raise."""
    matched: list[str] = []
    spellings: dict[str, str] = {}
    for name in declared:
        found = [name] if name in columns else [c for c in columns if c.lower() == name.lower()]
        # Two spellings of one column would silently shorten the declared key.
        if len(found) != 1 or spellings.setdefault(found[0], name) != name:
            raise InvalidRequestError(
                f"Primary key override for linked object {table!r} names column {name!r}, "
                "which does not identify one distinct reflected column. "
                "Correct pk_overrides to match the linked columns."
            )
        matched += found
    return matched


_AUTOLOAD = object()


def _unsupported(feature: str):
    def reflect(self, *args: Any, **kw: Any):
        if kw.get("_linked_autoload") is _AUTOLOAD:
            return ()
        raise NotImplementedError(f"Reflection of {feature} is unsupported for linked objects")

    return reflect


class _LinkedInspector(Inspector):
    # Both Table and MetaData use this hook in SQLAlchemy 2.0 and 2.1.
    # Mark only this batch. Direct calls must never imply that unsupported
    # metadata was checked and found empty.
    def _get_reflection_info(self, *args: Any, **kw: Any):
        # MetaData has already matched these names to its inventory. SQLAlchemy
        # can drop a large filter before calling the bulk methods.
        if kw.get("available") is not None and kw.get("filter_names") is not None:
            kw["_linked_selection"] = frozenset(kw["filter_names"])
        info = super()._get_reflection_info(*args, _linked_autoload=_AUTOLOAD, **kw)
        # SQLAlchemy skips key columns it did not reflect, leaving a partial key.
        # Check before it applies include_columns and exclude_columns.
        for table_key, key in list(info.pk_constraint.items()):
            if table_key not in info.columns:
                continue  # SQLAlchemy reports a missing table.
            columns = [column["name"] for column in info.columns[table_key]]
            declared = key["constrained_columns"]
            if isinstance(key, _OverrideKey):
                table = ".".join(filter(None, table_key))
                matched = _match_override_columns(table, declared, columns)
                info.pk_constraint[table_key] = _OverrideKey(key, constrained_columns=matched)
            elif not set(declared).issubset(columns):
                info.pk_constraint[table_key] = {"constrained_columns": [], "name": None}
        if info.columns:
            warnings.warn(
                "Linked autoload reflects only columns and primary keys. "
                "It omits foreign keys, indexes, unique and check constraints, "
                "table comments and table options.",
                SAWarning,
                stacklevel=3,
            )
        return info

    # DDL checkfirst calls the dialect directly. Leave both MSSQL existence
    # methods inherited so that they check the host where DDL will run.
    def has_table(
        self, table_name: str, schema: str | None = None, **kw: Any
    ) -> bool:
        with self._operation_context() as conn:
            return bool(self.dialect._linked_objects(conn, schema, [table_name], ObjectKind.ANY))

    if hasattr(Inspector, "has_multi_table"):  # SQLAlchemy 2.1+
        def has_multi_table(
            self, table_names: Sequence[str], schema: str | None = None, **kw: Any
        ) -> dict[tuple[str | None, str], bool]:
            if not table_names:
                return {}
            with self._operation_context() as conn:
                found = self.dialect._linked_objects(conn, schema, table_names, ObjectKind.ANY)
            return {(schema, name): name in found for name in table_names}

    has_index = _unsupported("indexes")
    get_schema_names = has_schema = _unsupported("schemas")
    get_sequence_names = has_sequence = _unsupported("sequences")
    get_temp_table_names = get_temp_view_names = _unsupported("temporary objects")
    get_materialized_view_names = _unsupported("materialized views")


class LinkedMSDialect(MSDialect_pyodbc):
    """
    Minimal dialect that reflects tables/columns via INFORMATION_SCHEMA on a
    SQL Server linked server.

    This dialect only customizes reflection; normal SQL compilation/execution is
    inherited from SQLAlchemy's MSSQL+pyodbc dialect.

    Required configuration (provided via URL query params or connect_args):
    - linked_server: the linked server name (first part)
    - database: the remote database/catalog name (second part)
    - schema: optional default schema for reflection (filters TABLE_SCHEMA)
    - pk_overrides: optional primary key overrides for tables/views that don't expose PKs

    Implemented reflection methods:
    - get_table_names()
    - get_columns(), get_multi_columns()
    - get_view_names()
    - get_view_definition() (best-effort; may return None if permissions prevent it)
    - get_pk_constraint(), get_multi_pk_constraint() (best-effort + optional overrides)
    """

    name = "linked_mssql"
    supports_statement_cache = True
    inspector = _LinkedInspector

    get_foreign_keys = get_multi_foreign_keys = _unsupported("foreign keys")
    get_indexes = get_multi_indexes = _unsupported("indexes")
    get_unique_constraints = get_multi_unique_constraints = _unsupported("unique constraints")
    get_check_constraints = get_multi_check_constraints = _unsupported("check constraints")
    get_table_comment = get_multi_table_comment = _unsupported("table comments")
    get_table_options = get_multi_table_options = _unsupported("table options")

    def __init__(
        self,
        *args: Any,
        linked_server: str | None = None,
        database: str | None = None,
        schema: str | None = None,
        pk_overrides: Any = None,
        **kwargs: Any,
    ):
        super().__init__(*args, **kwargs)
        self._linked_cfg: LinkedServerConfig | None = (
            LinkedServerConfig(linked_server, database, schema)
            if linked_server and database
            else None
        )
        self._pk_overrides: dict[tuple[str | None, str], list[str]] = _parse_pk_overrides(
            pk_overrides
        )

    def _set_cfg_from_connect_params(self, cparams: dict[str, Any]) -> None:
        # Allow passing via create_engine(..., connect_args={...}).
        linked_server = cparams.pop("linked_server", None)
        database = cparams.pop("database", None)
        schema = cparams.pop("schema", None)
        pk_overrides = cparams.pop("pk_overrides", None)
        if linked_server and database and self._linked_cfg is None:
            self._linked_cfg = LinkedServerConfig(
                str(linked_server), str(database), str(schema) if schema else None
            )
        if pk_overrides:
            self._pk_overrides.update(_parse_pk_overrides(pk_overrides))

    def connect(self, *cargs: Any, **cparams: Any):
        # Called for new DB-API connections; intercept our custom args so pyodbc
        # doesn't see them.
        self._set_cfg_from_connect_params(cparams)
        return super().connect(*cargs, **cparams)

    def _require_cfg(self) -> LinkedServerConfig:
        if self._linked_cfg is None:
            raise ValueError(
                "linked_server dialect requires 'linked_server' and 'database'. "
                "Provide them via URL query params or connect_args."
            )
        return self._linked_cfg

    def _effective_schema(self, schema: str | None) -> str | None:
        if schema is not None:
            return schema
        cfg = self._require_cfg()
        return cfg.default_schema

    def _object_schema(
        self,
        connection: Connection,
        name: str,
        schema: str | None,
        *,
        view_only: bool = False,
    ) -> str | None:
        effective = self._effective_schema(schema)
        if effective is not None:
            return effective

        # TABLES includes views and objects without keys. Constraint rows alone
        # cannot distinguish an unkeyed namesake from a unique table.
        source = _info_schema_4part(self._require_cfg(), "VIEWS" if view_only else "TABLES")
        stmt = text(f"SELECT TOP (2) TABLE_SCHEMA FROM {source} WHERE TABLE_NAME = :object_name")
        rows = connection.execute(stmt, {"object_name": name}).all()
        if len(rows) > 1:
            raise InvalidRequestError(
                f"Ambiguous linked object {name!r}. Specify a schema to select one match."
            )
        if not rows:
            return None
        (owner,) = rows[0]
        return owner

    def _linked_objects(
        self,
        connection: Connection,
        schema: str | None,
        filter_names: Sequence[str] | None = None,
        kind: ObjectKind = ObjectKind.TABLE,
        scope: ObjectScope = ObjectScope.DEFAULT,
        **kw: Any,
    ) -> dict[str, str]:
        """Map visible linked object names to their resolved schema."""
        selection = kw.get("_linked_selection") if kw.get("_linked_autoload") is _AUTOLOAD else None
        # An empty MetaData selection means nothing to load. A direct Inspector
        # call with an empty filter retains its unfiltered semantics.
        if selection is not None and not selection:
            return {}
        if ObjectScope.DEFAULT not in scope:
            return {}
        tables = ObjectKind.TABLE in kind
        views = ObjectKind.VIEW in kind
        if not (tables or views):
            return {}

        source = _info_schema_4part(self._require_cfg(), "TABLES")
        sql = f"SELECT TABLE_SCHEMA, TABLE_NAME FROM {source} WHERE 1=1"
        params = {}
        effective = self._effective_schema(schema)
        if effective is not None:
            sql += " AND TABLE_SCHEMA = :schema"
            params["schema"] = effective
        if not (tables and views):
            sql += " AND TABLE_TYPE = :object_type"
            params["object_type"] = "BASE TABLE" if tables else "VIEW"

        # Let the server match filtered names using its collation, while
        # retaining the spelling requested by Inspector (including autoload).
        if filter_names:
            sql += " AND TABLE_NAME = :object_name"
        stmt = text(sql)
        objects = {}
        names = dict.fromkeys(filter_names) if filter_names else [None]
        for requested in names:
            if requested is not None:
                params["object_name"] = requested
            for owner, name in connection.execute(stmt, params).all():
                key = requested if requested is not None else name
                if selection is not None and key not in selection:
                    continue
                if key in objects:
                    raise InvalidRequestError(
                        f"Ambiguous linked object {key!r}. Specify a schema to select one match."
                    )
                objects[key] = owner
        return objects

    def get_multi_columns(
        self, connection: Connection, schema: str | None = None, **kw: Any
    ) -> Iterator[tuple[tuple[str | None, str], list[dict[str, Any]]]]:
        objects = self._linked_objects(connection, schema, **kw)
        # Filtered keys can differ from the catalog spelling under SQL Server
        # collation. Keep those reads targeted, including single-table autoload.
        if kw.get("filter_names") or len(objects) < 2:
            for name, owner in objects.items():
                columns = self.get_columns(connection, name, schema=owner)
                if columns:
                    yield (schema, name), columns
            return

        grouped = defaultdict(list)
        for row in self._column_rows(connection, self._effective_schema(schema)):
            name = row["TABLE_NAME"]
            if objects.get(name) == row["TABLE_SCHEMA"]:
                grouped[name].append(row)
        for name in objects:
            if name in grouped:
                yield (schema, name), self._columns_from_rows(grouped[name])

    def get_multi_pk_constraint(
        self, connection: Connection, schema: str | None = None, **kw: Any
    ) -> Iterator[tuple[tuple[str | None, str], dict[str, Any]]]:
        try:
            objects = self._linked_objects(connection, schema, **kw)
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            return
        if not kw.get("filter_names") and len(objects) > 1:
            overrides = {
                name: self._pk_override(owner, name, objects) for name, owner in objects.items()
            }
            grouped = defaultdict(list)
            try:
                if not all(overrides.values()):
                    rows = self._pk_rows(connection, self._effective_schema(schema))
                    for owner, name, column, constraint in rows:
                        if objects.get(name) == owner:
                            grouped[name].append((column, constraint))
            except DBAPIError as error:
                if not _metadata_permission_denied(error):
                    raise
                # Retry individually below so one denial cannot hide other keys.
            else:
                for name in objects:
                    key = overrides[name] or self._pk_from_rows(grouped[name])
                    yield (schema, name), key
                return

        # Names chosen by a direct caller can be several spellings of one table.
        # Only names from the catalog show that two tables differ in case.
        from_catalog = not kw.get("filter_names") or kw.get("_linked_selection") is not None
        visible = objects if from_catalog else {}
        for name, owner in objects.items():
            yield (schema, name), self.get_pk_constraint(
                connection, name, schema=owner, _linked_visible=visible
            )

    def get_table_names(
        self, connection: Connection, schema: str | None = None, **kw: Any
    ) -> list[str]:
        cfg = self._require_cfg()
        eff_schema = self._effective_schema(schema)

        from_obj = _info_schema_4part(cfg, "TABLES")
        stmt = (
            f"SELECT TABLE_NAME "
            f"FROM {from_obj} "
            f"WHERE TABLE_TYPE = 'BASE TABLE'"
        )
        params: dict[str, Any] = {}
        if eff_schema is not None:
            stmt += " AND TABLE_SCHEMA = :schema"
            params["schema"] = eff_schema
        stmt += " ORDER BY TABLE_NAME"

        rows = connection.execute(text(stmt), params).all()
        return [r[0] for r in rows]

    def get_view_names(
        self, connection: Connection, schema: str | None = None, **kw: Any
    ) -> list[str]:
        cfg = self._require_cfg()
        eff_schema = self._effective_schema(schema)

        from_obj = _info_schema_4part(cfg, "VIEWS")
        stmt = f"SELECT TABLE_NAME FROM {from_obj} WHERE 1=1"
        params: dict[str, Any] = {}
        if eff_schema is not None:
            stmt += " AND TABLE_SCHEMA = :schema"
            params["schema"] = eff_schema
        stmt += " ORDER BY TABLE_NAME"

        rows = connection.execute(text(stmt), params).all()
        return [r[0] for r in rows]

    def get_view_definition(
        self,
        connection: Connection,
        view_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> str | None:
        """
        Best-effort view definition lookup via INFORMATION_SCHEMA.VIEWS.

        On SQL Server this may return NULL or raise if the user lacks VIEW
        DEFINITION permissions on the remote objects.
        """
        cfg = self._require_cfg()
        try:
            eff_schema = self._object_schema(connection, view_name, schema, view_only=True)
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            return None
        if eff_schema is None:
            return None

        from_obj = _info_schema_4part(cfg, "VIEWS")
        stmt = (
            f"SELECT VIEW_DEFINITION "
            f"FROM {from_obj} "
            f"WHERE TABLE_NAME = :view_name AND TABLE_SCHEMA = :schema"
        )
        params = {"view_name": view_name, "schema": eff_schema}

        try:
            row = connection.execute(text(stmt), params).first()
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            return None
        if row is None:
            return None
        (definition,) = row
        return definition

    def get_pk_constraint(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> dict[str, Any]:
        """
        Return primary key constraint information.

        Best-effort:
        Missing or inaccessible key metadata yields an empty key. Unexpected
        query errors propagate. Overrides require successful schema resolution.
        """
        try:
            eff_schema = self._object_schema(connection, table_name, schema)
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            return {"constrained_columns": [], "name": None}

        override = self._pk_override(eff_schema, table_name, kw.get("_linked_visible", {}))
        if override:
            return override
        if eff_schema is None:
            return {"constrained_columns": [], "name": None}

        try:
            rows = self._pk_rows(connection, eff_schema, table_name)
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            return {"constrained_columns": [], "name": None}
        return self._pk_from_rows(rows)

    def _pk_override(
        self, schema: str | None, name: str, visible: Mapping[str, str]
    ) -> dict[str, Any] | None:
        """Find a configured key. ``visible`` maps known catalog names to schemas."""
        best = None
        best_rank = None
        for (owner, table), cols in list(self._pk_overrides.items()):
            if not cols or table.lower() != name.lower():
                continue
            if owner is not None and (schema is None or owner.lower() != schema.lower()):
                continue
            # One schema holds both spellings, so the database is case-sensitive
            # and this override belongs to the other table.
            if table != name and table in visible and visible[table] == visible.get(name):
                continue
            rank = (owner is not None, table == name, owner == schema)
            if best_rank is None or rank >= best_rank:  # The last equal entry wins.
                best, best_rank = cols, rank
        if best is None:
            return None
        return _OverrideKey(constrained_columns=list(best), name=None)

    def _pk_rows(
        self, connection: Connection, schema: str | None, table_name: str | None = None
    ):
        cfg = self._require_cfg()
        tc = _info_schema_4part(cfg, "TABLE_CONSTRAINTS")
        kcu = _info_schema_4part(cfg, "KEY_COLUMN_USAGE")

        identity = "tc.TABLE_SCHEMA, tc.TABLE_NAME, " if table_name is None else ""
        stmt = (
            f"SELECT {identity}kcu.COLUMN_NAME, tc.CONSTRAINT_NAME "
            f"FROM {tc} tc "
            f"JOIN {kcu} kcu "
            f"  ON tc.CONSTRAINT_NAME = kcu.CONSTRAINT_NAME "
            f" AND tc.TABLE_SCHEMA = kcu.TABLE_SCHEMA "
            f" AND tc.TABLE_NAME = kcu.TABLE_NAME "
            f"WHERE tc.CONSTRAINT_TYPE = 'PRIMARY KEY' "
        )
        params = {}
        if table_name is not None:
            stmt += "  AND tc.TABLE_NAME = :table_name"
            params["table_name"] = table_name
        if schema is not None:
            stmt += " AND tc.TABLE_SCHEMA = :schema"
            params["schema"] = schema
        stmt += " ORDER BY kcu.ORDINAL_POSITION"
        return connection.execute(text(stmt), params).all()

    @staticmethod
    def _pk_from_rows(rows) -> dict[str, Any]:
        if not rows:
            return {"constrained_columns": [], "name": None}

        constrained_columns = [column for column, _ in rows]
        if None in constrained_columns:
            # Never expose part of a composite key as a complete identity.
            return {"constrained_columns": [], "name": None}
        name = rows[0][1]
        return {"constrained_columns": constrained_columns, "name": name}

    def get_columns(
        self,
        connection: Connection,
        table_name: str,
        schema: str | None = None,
        **kw: Any,
    ) -> list[dict[str, Any]]:
        eff_schema = self._object_schema(connection, table_name, schema)
        if eff_schema is None:
            return []
        return self._columns_from_rows(self._column_rows(connection, eff_schema, table_name))

    def _column_rows(
        self, connection: Connection, schema: str | None, table_name: str | None = None
    ):
        from_obj = _info_schema_4part(self._require_cfg(), "COLUMNS")
        identity = "TABLE_SCHEMA, TABLE_NAME, " if table_name is None else ""
        stmt = (
            f"SELECT {identity}COLUMN_NAME, DATA_TYPE, "
            f"CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, "
            f"DATETIME_PRECISION, "
            f"IS_NULLABLE, COLUMN_DEFAULT "
            f"FROM {from_obj}"
        )
        params = {}
        if table_name is not None:
            stmt += " WHERE TABLE_NAME = :table_name"
            params["table_name"] = table_name
        if schema is not None:
            stmt += " AND" if table_name is not None else " WHERE"
            stmt += " TABLE_SCHEMA = :schema"
            params["schema"] = schema
        stmt += " ORDER BY ORDINAL_POSITION"
        return connection.execute(text(stmt), params).mappings().all()

    def _columns_from_rows(self, rows) -> list[dict[str, Any]]:
        cols: list[dict[str, Any]] = []
        for row in rows:
            colname = row["COLUMN_NAME"]
            dtype = row["DATA_TYPE"]
            char_len = row["CHARACTER_MAXIMUM_LENGTH"]
            num_prec = row["NUMERIC_PRECISION"]
            num_scale = row["NUMERIC_SCALE"]
            dt_prec = row["DATETIME_PRECISION"]
            is_nullable = row["IS_NULLABLE"]
            default = row["COLUMN_DEFAULT"]

            coltype = self._resolve_type(
                dtype,
                char_len=char_len,
                num_prec=num_prec,
                num_scale=num_scale,
                dt_prec=dt_prec,
            )

            cols.append(
                {
                    "name": colname,
                    "type": coltype,
                    "nullable": (str(is_nullable).upper() == "YES"),
                    "default": default,
                }
            )
        return cols

    def _resolve_type(
        self,
        dtype: Any,
        *,
        char_len: Any,
        num_prec: Any,
        num_scale: Any,
        dt_prec: Any,
    ) -> sqltypes.TypeEngine:
        if dtype is None:
            return sqltypes.NULLTYPE

        dtype_norm = str(dtype).lower()
        type_cls = self.ischema_names.get(dtype_norm)
        if type_cls is None:
            return sqltypes.NULLTYPE

        # Handle common parameterized types.
        try:
            if dtype_norm in {"varchar", "nvarchar", "char", "nchar", "binary", "varbinary"}:
                if char_len in (None, -1):
                    # SQL Server uses -1 for MAX for varchar/nvarchar/varbinary
                    return type_cls()  # type: ignore[misc]
                return type_cls(length=int(char_len))  # type: ignore[misc]
            if dtype_norm in {"decimal", "numeric"}:
                if num_prec is None:
                    return type_cls()  # type: ignore[misc]
                if num_scale is None:
                    return type_cls(precision=int(num_prec))  # type: ignore[misc]
                return type_cls(precision=int(num_prec), scale=int(num_scale))  # type: ignore[misc]
            if dtype_norm in {"datetime2", "time", "datetimeoffset"}:
                if dt_prec is None:
                    return type_cls()  # type: ignore[misc]
                return type_cls(precision=int(dt_prec))  # type: ignore[misc]
        except Exception:
            return sqltypes.NULLTYPE

        # Default for non-parameterized types.
        try:
            return type_cls()  # type: ignore[misc]
        except Exception:
            return sqltypes.NULLTYPE


