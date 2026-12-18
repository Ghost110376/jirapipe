"""S3 / Cloudflare R2 / MinIO Parquet destination with O(N) local staging and single upload compaction."""

from __future__ import annotations

import json
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from jirapipe.destinations.parquet import TABLE_PKS, merge_arrow_tables, rows_to_aligned_arrow_table
from jirapipe.transform import SyncBatch, parse_jira_timestamp


def parse_s3_uri(s3_uri: str) -> tuple[str, str]:
    """Parse s3://bucket/optional/prefix into (bucket, prefix_without_leading_or_trailing_slash)."""
    parsed = urlparse(s3_uri.strip())
    if parsed.scheme != "s3" or not parsed.netloc:
        raise ValueError(f"Invalid S3 URI '{s3_uri}'. Expected format: s3://bucket/prefix")
    prefix = parsed.path.strip("/")
    return parsed.netloc, prefix


class S3ParquetDestination:
    """Writes normalized Jira Parquet tables and _jirapipe_state.json directly to S3-compatible storage."""

    def __init__(
        self,
        s3_uri: str,
        partition_issues_by_project: bool = False,
        region: str | None = None,
        endpoint_url: str | None = None,
        filesystem: pafs.FileSystem | None = None,
    ) -> None:
        self.bucket, self.prefix = parse_s3_uri(s3_uri)
        self.partition_issues_by_project = partition_issues_by_project
        self.defers_commit = True

        if filesystem is not None:
            self.fs = filesystem
        else:
            fs_kwargs: dict[str, Any] = {}
            if region:
                fs_kwargs["region"] = region
            if endpoint_url:
                ep = endpoint_url.strip()
                if ep.startswith("http://"):
                    fs_kwargs["scheme"] = "http"
                    ep = ep[len("http://") :]
                elif ep.startswith("https://"):
                    fs_kwargs["scheme"] = "https"
                    ep = ep[len("https://") :]
                fs_kwargs["endpoint_override"] = ep.rstrip("/")
                # Force virtual/path-style safe behavior for R2/MinIO endpoints
                fs_kwargs["force_virtual_addressing"] = False
            self.fs = pafs.S3FileSystem(**fs_kwargs)

        self._staging_dir = Path(tempfile.mkdtemp(prefix="jirapipe-s3-"))
        self._chunk_seq = 0
        self._staged_targets: dict[str, tuple[str, list[Path]]] = {}

    def _object_path(self, rel_path: str) -> str:
        rel_clean = rel_path.lstrip("/")
        if self.prefix:
            return f"{self.bucket}/{self.prefix}/{rel_clean}"
        return f"{self.bucket}/{rel_clean}"

    def _exists(self, obj_path: str) -> bool:
        info = self.fs.get_file_info(obj_path)
        return info.type == pafs.FileType.File

    def _read_remote_parquet(self, obj_path: str) -> pa.Table | None:
        if not self._exists(obj_path):
            return None
        with self.fs.open_input_file(obj_path) as fh:
            return pq.read_table(fh)

    def _write_remote_parquet(self, obj_path: str, table: pa.Table) -> None:
        parent = obj_path.rsplit("/", 1)[0]
        if not isinstance(self.fs, pafs.S3FileSystem):
            self.fs.create_dir(parent, recursive=True)
        with self.fs.open_output_stream(obj_path) as fh:
            pq.write_table(table, fh, compression="snappy")

    def _load_state(self) -> dict[str, Any]:
        obj_path = self._object_path("_jirapipe_state.json")
        if not self._exists(obj_path):
            return {}
        with self.fs.open_input_stream(obj_path) as fh:
            raw = fh.readall().decode("utf-8")
        return json.loads(raw)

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
        obj_path = self._object_path("_jirapipe_state.json")
        if not isinstance(self.fs, pafs.S3FileSystem):
            self.fs.create_dir(obj_path.rsplit("/", 1)[0], recursive=True)
        payload = json.dumps(state, indent=2, sort_keys=True).encode("utf-8")
        with self.fs.open_output_stream(obj_path) as fh:
            fh.write(payload)

    def _stage_chunk(self, rel_target: str, pk: str, rows: list[dict[str, Any]]) -> int:
        if not rows:
            return 0
        self._chunk_seq += 1
        chunk_path = self._staging_dir / f"chunk-{self._chunk_seq:06d}.parquet"
        table = rows_to_aligned_arrow_table(rows)
        pq.write_table(table, chunk_path, compression="snappy")
        _, paths = self._staged_targets.setdefault(rel_target, (pk, []))
        paths.append(chunk_path)
        return len(rows)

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
                    written += self._stage_chunk(rel, "issue_id", rows)
                counts["issues"] = written
            else:
                counts["issues"] = self._stage_chunk("issues/part-00000.parquet", "issue_id", batch.issues)

        for table_name, pk in TABLE_PKS.items():
            if table_name == "issues":
                continue
            rows = getattr(batch, table_name, [])
            if rows:
                counts[table_name] = self._stage_chunk(f"{table_name}/part-00000.parquet", pk, rows)

        return counts

    def finalize(self) -> None:
        """Compact staged local chunks with remote S3 Parquet targets once per entity/partition."""
        try:
            for rel_target, (pk, chunk_paths) in self._staged_targets.items():
                obj_path = self._object_path(rel_target)
                existing_table = self._read_remote_parquet(obj_path)
                incoming_rows: list[dict[str, Any]] = []
                for cp in chunk_paths:
                    incoming_rows.extend(pq.read_table(cp).to_pylist())
                merged = merge_arrow_tables(existing_table, incoming_rows, pk)
                if merged is not None:
                    self._write_remote_parquet(obj_path, merged)
        finally:
            self._staged_targets.clear()
            if self._staging_dir.exists():
                shutil.rmtree(self._staging_dir, ignore_errors=True)
