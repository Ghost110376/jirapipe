from datetime import datetime, timezone

import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from jirapipe.destinations.s3_parquet import S3ParquetDestination, parse_s3_uri
from jirapipe.transform import transform_issue_batch


def test_parse_s3_uri():
    assert parse_s3_uri("s3://analytics-bucket/jira/prod/") == ("analytics-bucket", "jira/prod")
    assert parse_s3_uri("s3://analytics-bucket") == ("analytics-bucket", "")
    with pytest.raises(ValueError, match="Invalid S3 URI"):
        parse_s3_uri("https://example.com/bucket")


def test_s3_parquet_destination_stage_compact_and_watermark(tmp_path):
    root_dir = tmp_path / "s3_root"
    root_dir.mkdir()
    uri = "s3://analytics-bucket/warehouse/jira"

    dest = S3ParquetDestination(
        s3_uri=uri,
        partition_issues_by_project=True,
        filesystem=pafs.SubTreeFileSystem(str(root_dir), pafs.LocalFileSystem()),
    )
    raw = {
        "issue": {
            "id": "10",
            "key": "ENG-10",
            "fields": {
                "created": "2026-12-01T00:00:00Z",
                "updated": "2026-12-05T00:00:00Z",
                "project": {"key": "ENG", "name": "Engineering"},
                "issuetype": {"id": "1", "name": "Task", "subtask": False},
                "status": {"id": "1", "name": "Done"},
                "summary": "S3 test issue",
            },
        },
        "histories": [],
        "worklogs": [],
        "slas": [],
    }
    dest.write_batch(transform_issue_batch([raw], []))
    dest.finalize()

    wm = datetime(2026, 12, 5, 0, 0, tzinfo=timezone.utc)
    dest.save_watermark("https://demo.atlassian.net::ENG", wm, 1)
    assert dest.get_watermark("https://demo.atlassian.net::ENG") == wm

    target_file = root_dir / "analytics-bucket" / "warehouse" / "jira" / "issues" / "project=ENG" / "part-00000.parquet"
    assert target_file.exists()
    rows = pq.read_table(target_file).to_pylist()
    assert len(rows) == 1
    assert rows[0]["issue_key"] == "ENG-10"
