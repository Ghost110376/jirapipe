"""Atomic, DuckDB-ready Parquet destination writer with PK deduplication and schema evolution."""

from __future__ import annotations

import json
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from jirapipe.transform import SyncBatch, parse_jira_timestamp

TABLE_PKS: dict[str, str] = {
    "issues": "issue_id",
    "issue_field_history": "history_id",
    "sprints": "sprint_id",
    "worklogs": "worklog_id",
    "custom_fields": "field_id",
    "jsm_sla_cycles": "sla_cycle_id",
}


class ParquetDestination:
    """Writes normalized Jira tables to Parquet files with atomic upsert replacement."""

    def __init__(self, output_dir: str | Path, partition_issues_by_project: bool = False) -> None:
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.partition_issues_by_project = partition_issues_by_project
        self.state_path = self.output_dir / "_jirapipe_state.json"

    def _load_state(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {}
        return json.loads(self.state_path.read_text(encoding="utf-8"))

    def get_watermark(self, source_key: str) -> datetime | None:
        state = self._load_state()
        raw = (state.get(source_key) or {}).get("watermark_utc")
        return parse_jira_timestamp(raw)

    def save_watermark(self, source_key: str, watermark_utc: datetime, synced_issues: int) -> None:
        state = self._load_state()
        state[source_key] = {
            "watermark_utc": watermark_utc.astimezone(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "last_run_issues": synced_issues,
        }
        self._atomic_write_text(self.state_path, json.dumps(state, indent=2, sort_keys=True))

    @staticmethod
    def _atomic_write_text(target: Path, content: str) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".tmp-", suffix=".json")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(content)
            os.chmod(tmp_name, 0o644)
            os.replace(tmp_name, target)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    @staticmethod
    def _upsert_parquet_file(path: Path, pk: str, incoming_rows: list[dict[str, Any]]) -> int:
        if not incoming_rows:
            return 0
        path.parent.mkdir(parents=True, exist_ok=True)

        merged: dict[str, dict[str, Any]] = {}
        existing_schema: pa.Schema | None = None
        if path.exists():
            existing_table = pq.read_table(path)
            existing_schema = existing_table.schema
            for row in existing_table.to_pylist():
                key = str(row.get(pk) or "")
                if key:
                    merged[key] = row

        for row in incoming_rows:
            key = str(row.get(pk) or "")
            if key:
                merged[key] = row

        all_rows = list(merged.values())
        # Collect full column union in stable order so permissive Arrow schema captures new customfield_* cols.
        col_names: list[str] = []
        seen_cols: set[str] = set()
        for row in all_rows:
            for col in row.keys():
                if col not in seen_cols:
                    seen_cols.add(col)
                    col_names.append(col)

        normalized_rows = [{c: row.get(c) for c in col_names} for row in all_rows]
        new_table = pa.Table.from_pylist(normalized_rows)
        if existing_schema is not None:
            unified = pa.unify_schemas([existing_schema, new_table.schema], promote_options="permissive")
            # Align columns cleanly to unified schema
            cols_data = {
                name: new_table[name] if name in new_table.column_names else pa.nulls(new_table.num_rows, type=unified.field(name).type)
                for name in unified.names
            }
            new_table = pa.table(cols_data, schema=unified)

        fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=".tmp-", suffix=".parquet")
        os.close(fd)
        try:
            pq.write_table(new_table, tmp_name, compression="snappy")
            os.chmod(tmp_name, 0o644)
            os.replace(tmp_name, path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

        return len(incoming_rows)

    def write_batch(self, batch: SyncBatch) -> dict[str, int]:
        counts: dict[str, int] = {}

        if batch.issues:
            if self.partition_issues_by_project:
                by_proj: dict[str, list[dict[str, Any]]] = {}
                for row in batch.issues:
                    pkey = str(row.get("project_key") or "UNKNOWN")
                    by_proj.setdefault(pkey, []).append(row)
                written = 0
                for pkey, rows in by_proj.items():
                    part_path = self.output_dir / "issues" / f"project={pkey}" / "part-00000.parquet"
                    written += self._upsert_parquet_file(part_path, "issue_id", rows)
                counts["issues"] = written
            else:
                counts["issues"] = self._upsert_parquet_file(
                    self.output_dir / "issues" / "part-00000.parquet",
                    "issue_id",
                    batch.issues,
                )

        for table_name, pk in TABLE_PKS.items():
            if table_name == "issues":
                continue
            rows = getattr(batch, table_name, [])
            if rows:
                counts[table_name] = self._upsert_parquet_file(
                    self.output_dir / table_name / "part-00000.parquet",
                    pk,
                    rows,
                )

        return counts
