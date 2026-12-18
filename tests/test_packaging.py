"""Check the runtime version and public dialect entry point against the project."""

import tomllib
from pathlib import Path

import linked_sqlserver_dialect as dialect


def test_project_metadata_matches_runtime():
    root = Path(__file__).resolve().parents[1]
    with (root / "pyproject.toml").open("rb") as config:
        project = tomllib.load(config)["project"]

    assert project["version"] == dialect.__version__
    entry_points = project["entry-points"]["sqlalchemy.dialects"]
    cls = dialect.LinkedMSDialect_pyodbc
    assert entry_points["linked_mssql.pyodbc"] == f"{cls.__module__}:{cls.__name__}"
