"""PS-03 CI gate: static syntax checks over notebooks/, src/ and dashboards.

The same checks we ran interactively during the build (py_compile fails in Git
folders, so this parses with ast) — now enforced on every push:
- every repo notebook carries the Databricks notebook source header
- every notebook/module parses as valid Python once %magic lines are stripped
- every %run target exists in the repo
- the AI/BI dashboard JSON parses with named widgets on each page
"""
import ast
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]
NOTEBOOKS = sorted((ROOT / "notebooks").rglob("*.py"))
MODULES = sorted((ROOT / "src").rglob("*.py"))
DASHBOARDS = sorted((ROOT / "resources" / "dashboards").glob("*.lvdash.json"))


def _strip_magics(source: str) -> str:
    """Remove notebook magic lines (%run, %pip, %sh, %sql, %md ...) for ast.parse."""
    kept = []
    for line in source.splitlines():
        stripped = line.lstrip()
        kept.append("") if stripped.startswith(("%", "# MAGIC")) else kept.append(line)
    return "\n".join(kept)


def test_repo_has_the_ps03_pipeline_notebooks():
    names = {p.name for p in NOTEBOOKS}
    for expected in [
        "00_config.py", "01_bronze_streaming.py", "02_bronze_cdc_api_batch.py",
        "03_dq_quarantine_gate.py", "04_silver_dimensions.py", "05_silver_facts.py",
        "06_gold_analytics.py", "07_governance.py",
    ]:
        assert expected in names, f"pipeline notebook missing: {expected}"


def test_all_notebooks_have_notebook_source_header():
    for p in NOTEBOOKS:
        first = p.read_text().splitlines()[0]
        assert first.strip() == "# Databricks notebook source", f"{p}: missing notebook header"


def test_notebooks_and_modules_parse_after_magic_strip():
    for p in NOTEBOOKS + MODULES:
        src = _strip_magics(p.read_text())
        try:
            ast.parse(src)
        except SyntaxError as e:
            raise AssertionError(f"{p} does not parse: {e}") from e


def test_run_targets_exist():
    checked = 0
    for p in NOTEBOOKS:
        for line in p.read_text().splitlines():
            stripped = line.strip()
            # %run appears as a plain line in hand-written .py sources and as
            # "# MAGIC %run ..." in notebook-synced source format — count both.
            if stripped.startswith("%run") or stripped.startswith("# MAGIC %run"):
                target = stripped.split("%run", 1)[1].strip()
                resolved = (p.parent / target).resolve()
                assert resolved.with_name(resolved.name + ".py").exists() or resolved.exists(), f"{p}: %run target missing: {target}"
                checked += 1
    assert checked >= 7, f"expected >= 7 %run references (notebooks 01-07), found {checked}"


def test_dashboard_json_is_well_formed():
    assert DASHBOARDS, "no .lvdash.json under resources/dashboards"
    for p in DASHBOARDS:
        dash = json.loads(p.read_text())
        pages = dash.get("pages") or []
        assert pages, f"{p}: no pages"
        widgets = 0
        for page in pages:
            for entry in page.get("layout", []):
                widget = entry.get("widget") or {}
                assert widget.get("name"), f"{p}: layout entry without a named widget"
                widgets += 1
        assert widgets >= 11, f"{p}: expected >= 11 widgets, found {widgets}"
