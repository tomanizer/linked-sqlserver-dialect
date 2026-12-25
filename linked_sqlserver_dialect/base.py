from __future__ import annotations

import re
import sys
import threading
import warnings
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from sqlalchemy import bindparam, text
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


_MISSING_TARGET = (
    "linked_server dialect requires 'linked_server' and 'database'. "
    "Provide them via URL query params or connect_args. "
    "With a custom creator or pool, use the URL."
)
_NAME_SETTINGS = ("linked_server", "database", "schema")
_BATCH_SIZE = 100  # Names per statement. SQL Server allows 2,100 parameters.
_VIEW_DEFINITION_LIMIT = 4000  # INFORMATION_SCHEMA.VIEWS converts to nvarchar(4000).


def _warn(message: str) -> None:
    """Warn at the first line outside SQLAlchemy and this package, usually the user's."""
    level = 2
    frame = sys._getframe(1)
    while frame is not None:
        package = frame.f_globals.get("__name__", "").partition(".")[0]
        if package not in ("sqlalchemy", __package__):
            break
        level += 1
        frame = frame.f_back
    warnings.warn(message, SAWarning, stacklevel=level)


def _take_settings(options: dict[str, Any]) -> dict[str, Any]:
    """Remove this dialect's settings, so that they never reach pyodbc."""
    return {
        name: options.pop(name) for name in (*_NAME_SETTINGS, "pk_overrides") if name in options
    }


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
        if isinstance(raw_cols, str):
            cols = [c.strip() for c in raw_cols.split(",") if c.strip()]
        else:
            cols = [str(c).strip() for c in raw_cols if str(c).strip()]

        if "." in raw_key:
            schema, table = raw_key.split(".", 1)
            schema = schema.strip() or None
            table = table.strip()
        else:
            schema = None
            table = raw_key.strip()

        if not table or not cols:
            raise ValueError(f"pk_overrides entry {raw_key!r} must name a table and its columns")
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
    source = f"{_bracket(cfg.linked_server)}.{_bracket(cfg.database)}.[INFORMATION_SCHEMA].{_bracket(view)}"
    # Callers pass this to text(), which would read ":name" as a bound parameter.
    return source.replace(":", r"\:")


def _metadata_query(sql: str, names: Sequence[str] | None):
    """Prepare SQL that may contain ``IN :names``, a list of bound names."""
    stmt = text(sql)
    return stmt.bindparams(bindparam("names", expanding=True)) if names else stmt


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

    Required configuration (provided via URL query params or connect_args, which
    win field by field and are read once, at the first connection):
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
        self._names: dict[str, str | None] = {}
        self._linked_cfg: LinkedServerConfig | None = None
        # Advanced users edit this dict in place, so never replace it.
        self._pk_overrides: dict[tuple[str | None, str], list[str]] = {}
        self._known_overrides: dict[tuple[str | None, str], tuple[list[str], list[str]]] = {}
        self._applied: dict[str, dict[str, Any]] = {}
        self._settings_lock = threading.Lock()
        self._apply_settings("arguments", {
            "linked_server": linked_server, "database": database, "schema": schema,
            "pk_overrides": pk_overrides,
        })

    def _apply_settings(self, source: str, settings: dict[str, Any]) -> None:
        """
        Apply one source of settings, once. Later sources win.

        The URL arrives when the engine is created. SQLAlchemy passes
        connect_args only on each connection, and the first one fixes them.
        """
        if source in self._applied:
            first = self._applied[source]
            for name, value in settings.items():
                if value != first.get(name, self._names.get(name)):
                    raise ValueError(
                        f"{name!r} cannot change after it was first applied. Create another engine."
                    )
            return

        # Validate everything first, so that a failure changes nothing.
        given = {name: settings[name] for name in _NAME_SETTINGS if name in settings}
        for name, value in given.items():
            if value is not None and not isinstance(value, str):
                raise TypeError(f"{name!r} must be a string")
        added = _parse_pk_overrides(settings.get("pk_overrides"))
        names = {**self._names, **given}
        cfg = self._linked_cfg
        if given:
            cfg = None
            if names["linked_server"] and names["database"]:
                cfg = LinkedServerConfig(
                    names["linked_server"], names["database"], names["schema"] or None
                )
        overrides = self._pk_overrides
        if source == "connect_args" and cfg is None:
            if any(names.values()) or added or overrides:
                raise ValueError(_MISSING_TARGET)

        self._names, self._linked_cfg = names, cfg
        # Entries changed at runtime since the previous source win over this one.
        known = self._known_overrides
        changed = {
            key: cols
            for key, cols in list(overrides.items())
            if key not in known or cols is not known[key][0] or cols != known[key][1]
        }
        skip = changed.keys() | (known.keys() - overrides.keys())
        added = {key: cols for key, cols in added.items() if key not in skip}
        # The last of several equal matches applies, so keep the winners last.
        for key, cols in (*added.items(), *changed.items()):
            overrides.pop(key, None)
            overrides[key] = cols
        known.update((key, (cols, list(cols))) for key, cols in added.items())
        self._applied[source] = settings

    def connect(self, *cargs: Any, **cparams: Any):
        # Called for each new DB-API connection, possibly by several threads.
        settings = _take_settings(cparams)
        with self._settings_lock:
            self._apply_settings("connect_args", settings)
        return super().connect(*cargs, **cparams)

    def _require_cfg(self) -> LinkedServerConfig:
        if self._linked_cfg is None:
            raise ValueError(_MISSING_TARGET)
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
        *,
        exact: dict[str, str] | None = None,
        **kw: Any,
    ) -> dict[str, str]:
        """
        Map visible linked object names to their resolved schema.

        Pass ``exact`` to discover several filtered names together. It receives
        those that a batched read can load.
        """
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
        names = list(dict.fromkeys(filter_names)) if filter_names else [None]
        if exact is not None and len(names) > 1:
            exact.update(
                self._exact_matches(connection, effective, names, params.get("object_type"))
            )
        for requested in names:
            if exact and requested in exact:
                rows = [(exact[requested], requested)]
            else:
                if requested is not None:
                    params["object_name"] = requested
                rows = connection.execute(stmt, params).all()
            for owner, name in rows:
                key = requested if requested is not None else name
                if selection is not None and key not in selection:
                    continue
                if key in objects:
                    raise InvalidRequestError(
                        f"Ambiguous linked object {key!r}. Specify a schema to select one match."
                    )
                objects[key] = owner
        return objects

    def _exact_matches(
        self,
        connection: Connection,
        schema: str | None,
        names: Sequence[str],
        object_type: str | None,
    ) -> dict[str, str]:
        """
        Map the names that a batched read can load to their one schema.

        Every other name needs a targeted lookup. Only the server knows which
        spellings it treats as equal, so it counts them: PARTITION BY compares
        names as the targeted lookups do. A name qualifies if it is the only
        member of its group. The count includes objects of other kinds, because
        COLUMNS does not tell a table from a view.
        """
        source = _info_schema_4part(self._require_cfg(), "TABLES")
        sql = (
            "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE, "
            "COUNT(*) OVER (PARTITION BY TABLE_SCHEMA, TABLE_NAME) AS SPELLINGS "
            f"FROM {source} WHERE TABLE_NAME IN :names"
        )
        params = {}
        if schema is not None:
            sql += " AND TABLE_SCHEMA = :schema"
            params["schema"] = schema
        stmt = _metadata_query(sql, names)
        owners = set()
        exact = {}
        try:
            for start in range(0, len(names), _BATCH_SIZE):
                chunk = names[start:start + _BATCH_SIZE]
                for owner, name, kind, spellings in connection.execute(
                    stmt, {"names": chunk, **params}
                ).all():
                    if object_type in (None, kind):
                        owners.add(owner)
                        if spellings == 1 and name in chunk:
                            exact[name] = owner
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            return {}  # Targeted lookups decide what a denial means.
        # A name found in two schemas must raise, which targeted lookups do.
        return exact if len(owners) == 1 else {}

    def _multi_objects(
        self, connection: Connection, schema: str | None, **kw: Any
    ) -> tuple[dict[str, str], dict[str, str]]:
        """Return all requested objects, then those to read together."""
        exact: dict[str, str] = {}
        objects = self._linked_objects(connection, schema, exact=exact, **kw)
        if kw.get("filter_names"):
            return objects, exact
        return objects, objects if len(objects) > 1 else {}

    def _batch_rows(
        self, read, connection: Connection, schema: str | None, batch: Mapping[str, str], **kw: Any
    ) -> Iterator[Any]:
        """Read metadata for several objects. Callers must drop rows of any others."""
        if not kw.get("filter_names"):
            if batch:
                yield from read(connection, self._effective_schema(schema))
            return
        names = list(batch)
        for start in range(0, len(names), _BATCH_SIZE):
            chunk = names[start:start + _BATCH_SIZE]
            # Exact matches share one schema.
            yield from read(connection, batch[chunk[0]], names=chunk)

    def get_multi_columns(
        self, connection: Connection, schema: str | None = None, **kw: Any
    ) -> Iterator[tuple[tuple[str | None, str], list[dict[str, Any]]]]:
        objects, batch = self._multi_objects(connection, schema, **kw)
        grouped = defaultdict(list)
        try:
            for row in self._batch_rows(self._column_rows, connection, schema, batch, **kw):
                name = row["TABLE_NAME"]
                if batch.get(name) == row["TABLE_SCHEMA"]:
                    grouped[name].append(row)
        except DBAPIError as error:
            if not kw.get("filter_names") or not _metadata_permission_denied(error):
                raise
            batch = {}
        for name, owner in objects.items():
            if name in batch:
                columns = self._columns_from_rows(grouped[name], owner, name)
            else:
                columns = self.get_columns(connection, name, schema=owner)
            if columns:
                yield (schema, name), columns

    def get_multi_pk_constraint(
        self, connection: Connection, schema: str | None = None, **kw: Any
    ) -> Iterator[tuple[tuple[str | None, str], dict[str, Any]]]:
        try:
            objects, batch = self._multi_objects(connection, schema, **kw)
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            return

        # Names chosen by a direct caller can be several spellings of one table.
        # Only names from the catalog show that two tables differ in case.
        from_catalog = not kw.get("filter_names") or kw.get("_linked_selection") is not None
        visible = objects if from_catalog else {}
        overrides = {name: self._pk_override(owner, name, visible) for name, owner in batch.items()}
        unkeyed = {name: owner for name, owner in batch.items() if not overrides[name]}
        grouped = defaultdict(list)
        try:
            for owner, name, column, constraint in self._batch_rows(
                self._pk_rows, connection, schema, unkeyed, **kw
            ):
                if unkeyed.get(name) == owner:
                    grouped[name].append((column, constraint))
        except DBAPIError as error:
            if not _metadata_permission_denied(error):
                raise
            batch = {}  # Read keys one by one, so that one denial cannot hide others.
        for name, owner in objects.items():
            if name in batch:
                key = overrides[name] or self._pk_from_rows(grouped[name])
            else:
                key = self.get_pk_constraint(
                    connection, name, schema=owner, _linked_visible=visible
                )
            yield (schema, name), key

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
        DEFINITION permissions on the remote objects. INFORMATION_SCHEMA keeps
        only the first 4,000 characters, so a text of that length warns.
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
        # SQL Server counts UTF-16 code units and can cut a surrogate pair in half.
        if (
            definition is not None
            and len(definition.encode("utf-16-le", "surrogatepass")) // 2 >= _VIEW_DEFINITION_LIMIT
        ):
            _warn(
                f"The definition of linked view {f'{eff_schema}.{view_name}'!r} reached the "
                f"{_VIEW_DEFINITION_LIMIT:,}-character limit of INFORMATION_SCHEMA "
                "and may be cut off"
            )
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
        self,
        connection: Connection,
        schema: str | None,
        table_name: str | None = None,
        names: Sequence[str] | None = None,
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
        if names:
            stmt += " AND tc.TABLE_NAME IN :names"
            params["names"] = names
        if schema is not None:
            stmt += " AND tc.TABLE_SCHEMA = :schema"
            params["schema"] = schema
        stmt += " ORDER BY kcu.ORDINAL_POSITION"
        return connection.execute(_metadata_query(stmt, names), params).all()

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
        rows = self._column_rows(connection, eff_schema, table_name)
        return self._columns_from_rows(rows, eff_schema, table_name)

    def _column_rows(
        self,
        connection: Connection,
        schema: str | None,
        table_name: str | None = None,
        names: Sequence[str] | None = None,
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
        if names:
            stmt += " WHERE TABLE_NAME IN :names"
            params["names"] = names
        if schema is not None:
            stmt += " AND" if params else " WHERE"
            stmt += " TABLE_SCHEMA = :schema"
            params["schema"] = schema
        stmt += " ORDER BY ORDINAL_POSITION"
        return connection.execute(_metadata_query(stmt, names), params).mappings().all()

    def _columns_from_rows(self, rows, schema: str, table_name: str) -> list[dict[str, Any]]:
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
            if coltype is sqltypes.NULLTYPE:
                # A CLR type is named by its author, so repr() escapes the names.
                _warn(
                    f"Did not recognize type {dtype!r} of column {colname!r} "
                    f"in linked object {f'{schema}.{table_name}'!r}"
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


