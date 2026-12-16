"""Validate the local LiveCold runtime prerequisites and configuration files."""
from __future__ import annotations

import argparse
import ast
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIRED_DIRECTORIES = ("core", "dashboard", "decision_engine", "pipeline", "sim", "watched_docs")


def validate(root: Path = ROOT) -> list[str]:
    """Return actionable validation errors; an empty list means checks passed."""
    issues: list[str] = []
    if sys.version_info < (3, 11):
        issues.append("Python 3.11 or newer is required.")

    for directory in REQUIRED_DIRECTORIES:
        if not (root / directory).is_dir():
            issues.append(f"Required project directory is missing: {directory}/")

    manifest = root / "pyproject.toml"
    try:
        import tomllib
        project = tomllib.loads(manifest.read_text(encoding="utf-8")).get("project", {})
        if project.get("name") != "LiveCold" or project.get("version") != "1.0.0":
            issues.append("pyproject.toml must declare project name LiveCold and version 1.0.0.")
        if not isinstance(project.get("dependencies"), list):
            issues.append("pyproject.toml must contain a dependency list.")
    except (OSError, ValueError) as error:
        issues.append(f"Cannot parse pyproject.toml: {error}")

    entry = root / "main.py"
    try:
        ast.parse(entry.read_text(encoding="utf-8"), filename=str(entry))
    except (OSError, SyntaxError) as error:
        issues.append(f"Cannot validate main.py: {error}")
    return issues


def main() -> int:
    parser = argparse.ArgumentParser(description="Check LiveCold project prerequisites and configuration.")
    parser.parse_args()
    issues = validate()
    if issues:
        for issue in issues:
            print(f"ERROR: {issue}", file=sys.stderr)
        return 1
    print("LiveCold configuration checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
