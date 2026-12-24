from __future__ import annotations

from sqlalchemy.engine import URL

from .base import LinkedMSDialect, _take_settings


class LinkedMSDialect_pyodbc(LinkedMSDialect):
    driver = "pyodbc"
    supports_statement_cache = True

    def create_connect_args(self, url: URL):
        # Pull our custom options from query params so they don't get passed into
        # pyodbc.connect(). Keep everything else as normal for MSSQL+pyodbc.
        q = dict(url.query)

        settings = _take_settings(q)
        for name, value in settings.items():
            if not isinstance(value, str):
                # Never show the value or the URL, which can hold a password.
                raise ValueError(f"URL parameter {name!r} must be given only once")
        self._apply_settings("URL", settings)

        # Rebuild URL with remaining query params.
        url = url.set(query=q)
        return super().create_connect_args(url)


