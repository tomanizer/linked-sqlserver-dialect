"""Check the wheel before importing the package can register the dialect."""

import sysconfig
import tomllib
from importlib.metadata import distribution
from pathlib import Path

from sqlalchemy.dialects import registry


project = tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))["project"]
dist = distribution(project["name"])
entry, = dist.entry_points.select(group="sqlalchemy.dialects", name="linked_mssql.pyodbc")
dialect = registry.load(entry.name)

import linked_sqlserver_dialect as package  # noqa: E402

installed = Path(sysconfig.get_path("purelib")) / "linked_sqlserver_dialect" / "__init__.py"
if Path(package.__file__).resolve() != installed.resolve() or installed.is_symlink():
    raise SystemExit("Dialect did not load from the installed wheel")
if dist.version != project["version"] or package.__version__ != dist.version:
    raise SystemExit("Dialect version differs from the project metadata")
if dialect is not package.LinkedMSDialect_pyodbc:
    raise SystemExit("Unexpected dialect entry point")
print(f"Verified installed {project['name']} {dist.version} via {entry.name}")
