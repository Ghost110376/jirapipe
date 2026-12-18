"""Atomic, DuckDB-ready Parquet destination writer with deferred O(N) compaction and PK deduplication."""

from __future__ import annotations

import json
import os
import shutil
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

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


def rows_to_aligned_arrow_table(
    rows: list[dict[str, Any]],
    existing_schema: pa.Schema | None = None,
) -> pa.Table:
    """Convert row dicts to a PyArrow Table aligned with any prior schema via permissive unification."""
    col_names: list[str] = []
    seen_cols: set[str] = set()
    for row in rows:
        for col in row.keys():
            if col not in seen_cols:
                seen_cols.add(col)
                col_names.append(col)

    normalized_rows = [{c: row.get(c) for c in col_names} for row in rows]
    new_table = pa.Table.from_pylist(normalized_rows)
    if existing_schema is not None:
        unified = pa.unify_schemas([existing_schema, new_table.schema], promote_options="permissive")
        cols_data = {
            name: (
                new_table[name]
                if name in new_table.column_names
                else pa.nulls(new_table.num_rows, type=unified.field(name).type)
            )
            for name in unified.names
        }
        new_table = pa.table(cols_data, schema=unified)
    return new_table


def merge_arrow_tables(
    existing_table: pa.Table | None,
    incoming_rows: list[dict[str, Any]],
    pk: str,
) -> pa.Table | None:
    """Merge existing Parquet table and incoming rows, keeping the latest row per primary key."""
    if not incoming_rows and existing_table is None:
        return None
    merged: dict[str, dict[str, Any]] = {}
    existing_schema: pa.Schema | None = None
    if existing_table is not None:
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
    if not all_rows:
        return existing_table
    return rows_to_aligned_arrow_table(all_rows, existing_schema=existing_schema)


class ParquetDestination:
    """Writes normalized Jira tables to Parquet files with optional deferred end-of-run compaction."""

    def __init__(
        self,
        output_dir: str | Path,
        partition_issues_by_project: bool = False,
        deferred_compaction: bool = False,
    ) -> None:
        self.output_dir = Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.partition_issues_by_project = partition_issues_by_project
        self.deferred_compaction = deferred_compaction
        self.defers_commit = deferred_compaction
        self.state_path = self.output_dir / "_jirapipe_state.json"
        self._staging_dir: Path | None = None
        self._chunk_seq = 0
        # Map relative target path (e.g. "issues/part-00000.parquet") -> (pk, list[staged_chunk_paths])
        self._staged_targets: dict[str, tuple[str, list[Path]]] = {}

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
    def _atomic_write_arrow(path: Path, table: pa.Table) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=".tmp-", suffix=".parquet")
        os.close(fd)
        try:
            pq.write_table(table, tmp_name, compression="snappy")
            os.chmod(tmp_name, 0o644)
            os.replace(tmp_name, path)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    @classmethod
    def _upsert_parquet_file(cls, path: Path, pk: str, incoming_rows: list[dict[str, Any]]) -> int:
        if not incoming_rows:
            return 0
        existing_table = pq.read_table(path) if path.exists() else None
        merged_table = merge_arrow_tables(existing_table, incoming_rows, pk)
        if merged_table is not None:
            cls._atomic_write_arrow(path, merged_table)
        return len(incoming_rows)

    def _stage_chunk(self, rel_target: str, pk: str, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        if self._staging_dir is None:
            self._staging_dir = self.output_dir / f".staging_{uuid.uuid4().hex[:10]}"
            self._staging_dir.mkdir(parents=True, exist_ok=True)
        self._chunk_seq += 1
        chunk_path = self._staging_dir / f"chunk-{self._chunk_seq:06d}.parquet"
        table = rows_to_aligned_arrow_table(rows)
        pq.write_table(table, chunk_path, compression="snappy")
        _, paths = self._staged_targets.setdefault(rel_target, (pk, []))
        paths.append(chunk_path)
        return len(rows)

    def _write_or_stage(self, rel_target: str, pk: str, rows: list[dict[str, Any]]) -> int:
        if self.deferred_compaction:
            return self._stage_chunk(rel_target, pk, rows)
        return self._upsert_parquet_file(self.output_dir / rel_target, pk, rows)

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
                    rel = f"issues/project={pkey}/part-00000.parquet"
                    written += self._write_or_stage(rel, "issue_id", rows)
                counts["issues"] = written
            else:
                counts["issues"] = self._write_or_stage("issues/part-00000.parquet", "issue_id", batch.issues)

        for table_name, pk in TABLE_PKS.items():
            if table_name == "issues":
                continue
            rows = getattr(batch, table_name, [])
            if rows:
                counts[table_name] = self._write_or_stage(f"{table_name}/part-00000.parquet", pk, rows)

        return counts

    def finalize(self) -> None:
        """Compact all staged chunks into atomic PK-deduplicated target Parquet files once."""
        if not self._staged_targets:
            return
        try:
            for rel_target, (pk, chunk_paths) in self._staged_targets.items():
                target_path = self.output_dir / rel_target
                existing_table = pq.read_table(target_path) if target_path.exists() else None
                incoming_rows: list[dict[str, Any]] = []
                for cp in chunk_paths:
                    incoming_rows.extend(pq.read_table(cp).to_pylist())
                merged = merge_arrow_tables(existing_table, incoming_rows, pk)
                if merged is not None:
                    self._atomic_write_arrow(target_path, merged)
        finally:
            self._staged_targets.clear()
            if self._staging_dir is not None and self._staging_dir.exists():
                shutil.rmtree(self._staging_dir, ignore_errors=True)
            self._staging_dir = None
