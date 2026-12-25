"""Garde-fous d'architecture : isolation du simulateur et centralisation de la config."""

from __future__ import annotations

import ast
from pathlib import Path

INGESTION_SRC = Path(__file__).resolve().parents[1] / "src"


def _imported_modules(path: Path) -> set[str]:
    modules: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            modules |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
    return modules


def test_production_ingestion_never_imports_simulation():
    """Les connecteurs, loaders et utils ne doivent jamais dépendre du simulateur."""
    offenders: dict[str, list[str]] = {}
    for sub in ("connectors", "loaders", "utils"):
        for py_file in (INGESTION_SRC / sub).rglob("*.py"):
            bad = [m for m in _imported_modules(py_file) if "simulation" in m]
            if bad:
                offenders[str(py_file.relative_to(INGESTION_SRC))] = sorted(bad)
    assert offenders == {}


def test_only_config_reads_environment():
    """Seul utils/config.py est autorisé à lire os.environ ou os.getenv."""
    offenders = [
        str(p.relative_to(INGESTION_SRC))
        for p in INGESTION_SRC.rglob("*.py")
        if p.name != "config.py"
        and ("os.environ" in p.read_text(encoding="utf-8") or "os.getenv" in p.read_text("utf-8"))
    ]
    assert offenders == []
