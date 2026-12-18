from types import SimpleNamespace

import pytest
from google.cloud import bigquery

from jirapipe.destinations.bigquery import BQ_TABLE_SCHEMAS, BigQueryDestination
from jirapipe.transform import SyncBatch, transform_issue_batch


class FakeBQClient:
    def __init__(self):
        self.tables: dict[str, bigquery.Table] = {}
        self.queries: list[str] = []
        self.loaded: list[tuple[str, list[dict]]] = []

    def create_dataset(self, dataset, exists_ok=True):
        return dataset

    def create_table(self, table, exists_ok=True):
        tid = f"{table.project}.{table.dataset_id}.{table.table_id}"
        if tid not in self.tables or not exists_ok:
            self.tables[tid] = table
        return self.tables[tid]

    def get_table(self, table_id):
        return self.tables[table_id]

    def update_table(self, table, fields):
        tid = f"{table.project}.{table.dataset_id}.{table.table_id}"
        self.tables[tid] = table
        return table

    def load_table_from_json(self, rows, table_id, job_config=None):
        self.loaded.append((table_id, rows))
        return SimpleNamespace(result=lambda: None)

    def query(self, sql, job_config=None):
        self.queries.append(sql)
        return SimpleNamespace(result=lambda: [])

    def delete_table(self, table_id, not_found_ok=True):
        self.tables.pop(table_id, None)


def test_bigquery_schema_evolution_and_merge_upsert():
    fake = FakeBQClient()
    dest = BigQueryDestination(project_id="my-gcp", dataset_id="jirapipe", client=fake)  # type: ignore[arg-type]

    issues_tbl = fake.get_table("my-gcp.jirapipe.issues")
    assert len(issues_tbl.schema) == len(BQ_TABLE_SCHEMAS["issues"][1])

    fields_meta = [{"id": "customfield_10200", "name": "MRR", "custom": True, "schema": {"type": "number"}}]
    batch = transform_issue_batch(
        [
            {
                "issue": {
                    "id": "55",
                    "key": "ENG-55",
                    "fields": {
                        "created": "2026-12-01T00:00:00Z",
                        "updated": "2026-12-02T00:00:00Z",
                        "project": {"key": "ENG", "name": "Eng"},
                        "issuetype": {"id": "1", "name": "Story", "subtask": False},
                        "status": {"id": "1", "name": "Open"},
                        "summary": "BQ sync",
                        "customfield_10200": 49.0,
                    },
                },
                "histories": [],
                "worklogs": [],
                "slas": [],
            }
        ],
        fields_meta,
    )

    counts = dest.write_batch(batch)
    assert counts["issues"] == 1

    evolved_schema = fake.get_table("my-gcp.jirapipe.issues").schema
    cf_field = next(f for f in evolved_schema if f.name == "customfield_10200")
    assert cf_field.field_type == "FLOAT64"

    assert any("MERGE `my-gcp.jirapipe.issues`" in q for q in fake.queries)
    assert any(not tid.endswith("issues") and "__stg_" in tid for tid, _ in fake.loaded)


def test_bigquery_rejects_invalid_identifiers():
    fake = FakeBQClient()
    for bad_project in ["", "proj; DROP TABLE x", "proj/slash", "proj`tick`"]:
        with pytest.raises(ValueError, match="Invalid BigQuery project_id"):
            BigQueryDestination(project_id=bad_project, dataset_id="jirapipe", client=fake)  # type: ignore[arg-type]

    for bad_dataset in ["", "bad-dash", "ds; SELECT 1", "ds.dot"]:
        with pytest.raises(ValueError, match="Invalid BigQuery dataset_id"):
            BigQueryDestination(project_id="my-gcp:proj.1", dataset_id=bad_dataset, client=fake)  # type: ignore[arg-type]


def test_bigquery_merge_deduplicates_duplicate_pks():
    fake = FakeBQClient()
    dest = BigQueryDestination(project_id="my-gcp", dataset_id="jirapipe", client=fake)  # type: ignore[arg-type]

    batch = SyncBatch(
        issues=[
            {"issue_id": "55", "issue_key": "ENG-55", "project_key": "ENG", "summary": "First"},
            {"issue_id": "55", "issue_key": "ENG-55", "project_key": "ENG", "summary": "Latest"},
            {"issue_id": "56", "issue_key": "ENG-56", "project_key": "ENG", "summary": "Unique"},
        ]
    )

    counts = dest.write_batch(batch)
    assert counts["issues"] == 2
    issues_loads = [rows for tid, rows in fake.loaded if ".issues__stg_" in tid]
    assert len(issues_loads) == 1
    assert [(r["issue_id"], r["summary"]) for r in issues_loads[0]] == [
        ("55", "Latest"),
        ("56", "Unique"),
    ]


def test_bigquery_deferred_merge_runs_once_in_finalize():
    fake = FakeBQClient()
    dest = BigQueryDestination(
        project_id="my-gcp",
        dataset_id="jirapipe",
        client=fake,  # type: ignore[arg-type]
        deferred_merge=True,
    )
    dest.write_batch(SyncBatch(issues=[{"issue_id": "1", "issue_key": "ENG-1", "summary": "First"}]))
    dest.write_batch(SyncBatch(issues=[{"issue_id": "1", "issue_key": "ENG-1", "summary": "Final"}]))
    assert fake.queries == []
    dest.finalize()
    merges = [q for q in fake.queries if "MERGE `my-gcp.jirapipe.issues`" in q]
    assert len(merges) == 1
