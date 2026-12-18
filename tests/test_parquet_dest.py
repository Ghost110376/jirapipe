import os
import stat
from datetime import datetime, timezone

import pyarrow.parquet as pq

from jirapipe.destinations.parquet import ParquetDestination
from jirapipe.transform import transform_issue_batch


def test_parquet_idempotent_upsert_and_schema_evolution(tmp_path):
    fields_meta = [
        {"id": "customfield_10010", "name": "Score", "custom": True, "schema": {"type": "number"}},
        {"id": "customfield_10011", "name": "Region", "custom": True, "schema": {"type": "string"}},
    ]
    raw_1 = {
        "issue": {
            "id": "1",
            "key": "ENG-1",
            "fields": {
                "created": "2026-12-01T00:00:00Z",
                "updated": "2026-12-02T00:00:00Z",
                "project": {"key": "ENG", "name": "Eng"},
                "issuetype": {"id": "1", "name": "Story", "subtask": False},
                "status": {"id": "1", "name": "To Do"},
                "summary": "Initial",
                "customfield_10010": 3,
            },
        },
        "histories": [],
        "worklogs": [],
        "slas": [],
    }
    dest = ParquetDestination(tmp_path)
    b1 = transform_issue_batch([raw_1], fields_meta)
    dest.write_batch(b1)

    # Second run updates ENG-1 and introduces customfield_10011 (schema evolution)
    raw_2 = {
        "issue": {
            "id": "1",
            "key": "ENG-1",
            "fields": {
                "created": "2026-12-01T00:00:00Z",
                "updated": "2026-12-03T00:00:00Z",
                "project": {"key": "ENG", "name": "Eng"},
                "issuetype": {"id": "1", "name": "Story", "subtask": False},
                "status": {"id": "2", "name": "Done"},
                "summary": "Updated",
                "customfield_10010": 3,
                "customfield_10011": "us-east",
            },
        },
        "histories": [],
        "worklogs": [],
        "slas": [],
    }
    b2 = transform_issue_batch([raw_2], fields_meta)
    dest.write_batch(b2)

    tbl = pq.read_table(tmp_path / "issues" / "part-00000.parquet")
    rows = tbl.to_pylist()
    assert len(rows) == 1
    assert rows[0]["summary"] == "Updated"
    assert rows[0]["status_name"] == "Done"
    assert rows[0]["customfield_10011"] == "us-east"

    wm = datetime(2026, 12, 3, 0, 0, tzinfo=timezone.utc)
    dest.save_watermark("site::ENG", wm, 1)
    assert dest.get_watermark("site::ENG") == wm

    parquet_mode = stat.S_IMODE(os.stat(tmp_path / "issues" / "part-00000.parquet").st_mode)
    state_mode = stat.S_IMODE(os.stat(tmp_path / "_jirapipe_state.json").st_mode)
    assert parquet_mode == 0o644
    assert state_mode == 0o644


def test_parquet_deferred_compaction_cleans_staging(tmp_path):
    raw_1 = {
        "issue": {
            "id": "1",
            "key": "ENG-1",
            "fields": {
                "created": "2026-12-01T00:00:00Z",
                "updated": "2026-12-02T00:00:00Z",
                "project": {"key": "ENG", "name": "Eng"},
                "issuetype": {"id": "1", "name": "Story", "subtask": False},
                "status": {"id": "1", "name": "To Do"},
                "summary": "Batch 1",
            },
        },
        "histories": [],
        "worklogs": [],
        "slas": [],
    }
    raw_2 = {
        "issue": {
            "id": "1",
            "key": "ENG-1",
            "fields": {
                "created": "2026-12-01T00:00:00Z",
                "updated": "2026-12-03T00:00:00Z",
                "project": {"key": "ENG", "name": "Eng"},
                "issuetype": {"id": "1", "name": "Story", "subtask": False},
                "status": {"id": "2", "name": "Done"},
                "summary": "Batch 2 Latest",
            },
        },
        "histories": [],
        "worklogs": [],
        "slas": [],
    }
    dest = ParquetDestination(tmp_path, deferred_compaction=True)
    dest.write_batch(transform_issue_batch([raw_1], []))
    assert not (tmp_path / "issues" / "part-00000.parquet").exists()
    dest.write_batch(transform_issue_batch([raw_2], []))
    dest.finalize()

    tbl = pq.read_table(tmp_path / "issues" / "part-00000.parquet")
    rows = tbl.to_pylist()
    assert len(rows) == 1
    assert rows[0]["summary"] == "Batch 2 Latest"
    assert not any(p.name.startswith(".staging_") for p in tmp_path.iterdir())
