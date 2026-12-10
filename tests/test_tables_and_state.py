"""Tests for dev schemas and destination table ownership."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import yaml

SCRIPTS = Path(__file__).resolve().parents[1] / "skills/fivetran-to-lakeflow-migration/scripts"
sys.path.insert(0, str(SCRIPTS))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import generate_bundle
from ftlfc.bundle import build_bundle, bundle_roots
from ftlfc.workspace import WorkspaceError, cli_table_list
from test_bundle import _item, _plan

OTHER = "/Workspace/Users/me@example.com/.bundle/fivetran_migration_priyal/dev/state/metadata.json"
OWN = "/Workspace/Users/me@example.com/.bundle/acme/dev/state/metadata.json"
ROOTS = bundle_roots({"bundle": {"name": "acme"}}, "me@example.com")


def _workspace(tables: dict[tuple[str, str], list[dict]], pipelines: dict[str, dict]):
    def list_tables(catalog: str, schema: str) -> list[dict]:
        return tables.get((catalog, schema), [])

    def get(pipeline_id: str) -> dict | None:
        return pipelines.get(pipeline_id)

    return list_tables, get


def _pipeline(name: str, path: str | None) -> dict:
    spec = {"deployment": {"kind": "BUNDLE", "metadata_file_path": path}} if path else {}
    return {"name": name, "spec": spec}


class TestDevSchema:
    def test_dev_target_sets_a_schema_suffix(self) -> None:
        root = yaml.safe_load(build_bundle(_plan(_item()), "acme")["databricks.yml"])
        assert root["variables"]["schema_suffix"]["default"] == ""
        assert root["targets"]["dev"]["variables"]["schema_suffix"] == "_dev"
        assert "schema_suffix" not in root["targets"]["prod"]["variables"]

    def test_pipeline_and_objects_use_the_suffix(self) -> None:
        files = build_bundle(_plan(_item()), "acme")
        pipeline = yaml.safe_load(files["resources/sales_abc.pipeline.yml"])["resources"][
            "pipelines"
        ]["sales_abc"]
        assert pipeline["schema"] == "sales${var.schema_suffix}"
        table = pipeline["ingestion_definition"]["objects"][0]["table"]
        assert table["destination_schema"] == "sales${var.schema_suffix}"

    def test_readme_says_dev_has_its_own_schemas(self) -> None:
        assert "`<schema>_dev`" in build_bundle(_plan(_item()), "acme")["README.md"]


class TestTableConflicts:
    def test_table_owned_by_another_bundle_is_a_conflict(self) -> None:
        list_tables, get = _workspace(
            {("main_prod", "sales"): [{"name": "account", "pipeline_id": "p1"}]},
            {"p1": _pipeline("[dev me] lfc-sales-dev", OTHER)},
        )
        conflicts = generate_bundle.find_table_conflicts(
            _plan(_item()), "main_prod_dev", ROOTS, list_tables, get
        )
        assert conflicts == [
            {
                "target": "prod",
                "table": "main_prod.sales.account",
                "owner": (
                    "pipeline `p1` ([dev me] lfc-sales-dev), bundle `fivetran_migration_priyal`"
                ),
            }
        ]

    def test_dev_is_checked_in_its_own_schema(self) -> None:
        list_tables, get = _workspace(
            {("main_prod_dev", "sales_dev"): [{"name": "account", "pipeline_id": "p1"}]},
            {"p1": _pipeline("lfc-x-dev", None)},
        )
        conflicts = generate_bundle.find_table_conflicts(
            _plan(_item()), "main_prod_dev", ROOTS, list_tables, get
        )
        assert [(c["target"], c["table"]) for c in conflicts] == [
            ("dev", "main_prod_dev.sales_dev.account")
        ]
        assert "not from a bundle" in conflicts[0]["owner"]

    def test_table_from_this_bundle_is_not_a_conflict(self) -> None:
        list_tables, get = _workspace(
            {("main_prod_dev", "sales_dev"): [{"name": "account", "pipeline_id": "p1"}]},
            {"p1": _pipeline("[dev me] lfc-sales_abc-dev", OWN)},
        )
        assert (
            generate_bundle.find_table_conflicts(
                _plan(_item()), "main_prod_dev", ROOTS, list_tables, get
            )
            == []
        )

    def test_same_bundle_name_from_another_user_is_a_conflict(self) -> None:
        jane = "/Workspace/Users/jane@example.com/.bundle/acme/dev/state/metadata.json"
        list_tables, get = _workspace(
            {("main_prod_dev", "sales_dev"): [{"name": "account", "pipeline_id": "p1"}]},
            {"p1": _pipeline("[dev jane] lfc-sales_abc-dev", jane)},
        )
        conflicts = generate_bundle.find_table_conflicts(
            _plan(_item()), "main_prod_dev", ROOTS, list_tables, get
        )
        assert [c["table"] for c in conflicts] == ["main_prod_dev.sales_dev.account"]

    def test_table_owned_by_another_pipeline_in_this_bundle_is_a_conflict(self) -> None:
        list_tables, get = _workspace(
            {("main_prod_dev", "sales_dev"): [{"name": "account", "pipeline_id": "p2"}]},
            {"p2": _pipeline("[dev me] lfc-other_conn-dev", OWN)},
        )
        conflicts = generate_bundle.find_table_conflicts(
            _plan(_item()), "main_prod_dev", ROOTS, list_tables, get
        )
        assert [(c["target"], c["table"]) for c in conflicts] == [
            ("dev", "main_prod_dev.sales_dev.account")
        ]
        assert "lfc-other_conn-dev" in conflicts[0]["owner"]

    def test_plain_table_is_a_conflict(self) -> None:
        list_tables, get = _workspace(
            {("main_prod", "sales"): [{"name": "account", "table_type": "MANAGED"}]}, {}
        )
        conflicts = generate_bundle.find_table_conflicts(
            _plan(_item()), "main_prod_dev", ROOTS, list_tables, get
        )
        assert conflicts[0]["owner"] == "MANAGED not owned by a pipeline"

    def test_each_schema_is_listed_once(self) -> None:
        calls: list[tuple[str, str]] = []
        item = _item()
        item["objects"].append({**item["objects"][0], "destination_table": "contact"})
        generate_bundle.find_table_conflicts(
            _plan(item), "dev_cat", ROOTS, lambda c, s: calls.append((c, s)) or [], lambda i: None
        )
        assert calls == [("dev_cat", "sales_dev"), ("main_prod", "sales")]

    def test_readme_lists_conflicts(self) -> None:
        readme = build_bundle(
            _plan(_item()),
            "acme",
            table_conflicts=[{"target": "dev", "table": "c.s.t", "owner": "pipeline `p1`"}],
        )["README.md"]
        assert "## Table conflicts" in readme and "| dev | `c.s.t` | pipeline `p1` |" in readme

    def test_lookup_failure_warns_and_reports_nothing(self, monkeypatch, capsys) -> None:
        def broken(profile):
            def list_tables(catalog, schema):
                raise WorkspaceError("refresh token is invalid")

            return list_tables

        monkeypatch.setattr(generate_bundle, "cli_table_list", broken)
        monkeypatch.setattr(generate_bundle, "cli_pipeline_lookup", lambda p: lambda i: None)
        assert generate_bundle.check_tables(_plan(_item()), "dev_cat", ROOTS, "staging") == []
        assert "could not check destination tables" in capsys.readouterr().err

    def test_cli_lists_tables_and_treats_a_missing_schema_as_empty(self) -> None:
        calls: list[list[str]] = []

        def run(command, **kwargs):
            calls.append(command)
            if command[4] == "missing":
                return subprocess.CompletedProcess(
                    command, 1, "", "Error: Schema 'main.missing' does not exist."
                )
            return subprocess.CompletedProcess(command, 0, '[{"name": "users"}]', "")

        list_tables = cli_table_list("staging", runner=run)
        assert list_tables("main", "pd") == [{"name": "users"}]
        assert list_tables("main", "missing") == []
        assert calls[0][:6] == ["databricks", "tables", "list", "main", "pd", "--omit-columns"]


def test_end_to_end_conflict_lands_in_the_readme(tmp_path, monkeypatch) -> None:
    list_tables, get = _workspace(
        {("main_prod_dev", "sales_dev"): [{"name": "account", "pipeline_id": "p1"}]},
        {"p1": _pipeline("[dev me] lfc-sales-dev", OTHER)},
    )
    monkeypatch.setattr(generate_bundle, "cli_catalog_lookup", lambda p: lambda n: {})
    monkeypatch.setattr(generate_bundle, "cli_pipeline_search", lambda p: lambda f: [])
    monkeypatch.setattr(generate_bundle, "cli_pipeline_lookup", lambda p: get)
    monkeypatch.setattr(generate_bundle, "cli_table_list", lambda p: list_tables)
    monkeypatch.setattr(generate_bundle, "cli_current_user", lambda p: "me@example.com")
    monkeypatch.setattr(generate_bundle, "cli_workspace_path_lookup", lambda p: lambda x: None)
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(_plan(_item())))
    code = generate_bundle.main(
        [
            "-p",
            str(plan_path),
            "-o",
            str(tmp_path / "b"),
            "--name",
            "acme",
            "--databricks-profile",
            "staging",
        ]
    )
    assert code == 0
    readme = (tmp_path / "b/README.md").read_text()
    assert "`main_prod_dev.sales_dev.account`" in readme
    assert "fivetran_migration_priyal" in readme


def test_missing_dev_catalog_writes_dev_to_the_target_catalog(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(
        generate_bundle,
        "cli_catalog_lookup",
        lambda p: lambda n: {"name": n} if n == "main_prod" else None,
    )
    monkeypatch.setattr(generate_bundle, "cli_pipeline_search", lambda p: lambda f: [])
    monkeypatch.setattr(generate_bundle, "cli_pipeline_lookup", lambda p: lambda i: None)
    monkeypatch.setattr(generate_bundle, "cli_table_list", lambda p: lambda c, s: [])
    monkeypatch.setattr(generate_bundle, "cli_current_user", lambda p: "me@example.com")
    monkeypatch.setattr(generate_bundle, "cli_workspace_path_lookup", lambda p: lambda x: None)
    plan_path = tmp_path / "plan.json"
    plan_path.write_text(json.dumps(_plan(_item())))
    args = ["-p", str(plan_path), "-o", str(tmp_path / "b"), "--name", "acme"]
    assert generate_bundle.main([*args, "--databricks-profile", "staging"]) == 0
    root = yaml.safe_load((tmp_path / "b/databricks.yml").read_text())
    dev = root["targets"]["dev"]["variables"]
    assert dev["dest_catalog"] == "main_prod"
    assert dev["schema_suffix"] == "_dev"
