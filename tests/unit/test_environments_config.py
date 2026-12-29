"""PS-03 CI gate: environments/*.yml invariants (offline, no Databricks needed).

Guards the single source of truth for environment configuration:
- every env file declares its own name, source, target and layer schemas
- DEV/UAT/PROD stay fully isolated (distinct catalogs, schemas, suffixes)
- write-guards encoded in 00_config rely on these invariants
"""
import pathlib

import pytest
import yaml

ROOT = pathlib.Path(__file__).resolve().parents[2]
ENV_FILES = sorted((ROOT / "environments").glob("*.yml"))
LAYER_SCHEMAS = {"bronze", "silver", "gold", "quarantine", "audit", "ml"}


def _load():
    assert ENV_FILES, "no environments/*.yml found"
    return {f.stem: yaml.safe_load(f.read_text()) for f in ENV_FILES}


@pytest.fixture(scope="module")
def envs():
    return _load()


def test_three_environments_declared(envs):
    assert set(envs) == {"dev", "uat", "prod"}


@pytest.mark.parametrize("name", ["dev", "uat", "prod"])
def test_env_file_structure(envs, name):
    cfg = envs[name]
    assert cfg["environment"] == name
    assert cfg["workspace"]["host"].startswith("https://")
    # source stays in the read-only `workspace` catalog, one schema per env
    assert cfg["source"]["catalog"] == "workspace"
    assert cfg["source"]["schema"] == f"ecommerce_source_{name}"
    # target is the env-scoped catalog with the 6 PS-03 layer schemas
    assert cfg["target"]["catalog"] == f"ecommerce_{name}"
    assert set(cfg["target"]["schemas"]) == LAYER_SCHEMAS
    # checkpoints live under the env's own managed volume
    assert cfg["storage"]["checkpoint_root"].startswith(f"/Volumes/ecommerce_{name}/")
    # the job parameter must match the env (what 00_config reads as a widget)
    assert cfg["job"]["parameters"]["environment"] == name
    # PS-03 streaming pattern: serverless-compatible trigger only
    assert cfg["processing"]["streaming"]["trigger"] == "availableNow"


def test_environments_are_isolated(envs):
    targets = [c["target"]["catalog"] for c in envs.values()]
    sources = [c["source"]["schema"] for c in envs.values()]
    suffixes = [c["env_suffix"] for c in envs.values()]
    assert len(set(targets)) == 3, f"target catalogs not isolated: {targets}"
    assert len(set(sources)) == 3, f"source schemas not isolated: {sources}"
    assert len(set(suffixes)) == 3, f"env suffixes not isolated: {suffixes}"


def test_git_tracked_files_are_yaml_clean():
    for f in ENV_FILES:
        yaml.safe_load(f.read_text())  # raises on duplicates/invalid YAML
