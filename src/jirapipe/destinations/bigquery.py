"""BigQuery destination writer with SchemaField evolution and staging-table MERGE upserts."""

from __future__ import annotations

import re
import uuid
from datetime import datetime, timezone
from typing import Any

from google.cloud import bigquery

from jirapipe.transform import CUSTOMFIELD_COL_RE, SyncBatch, parse_jira_timestamp

BQ_PROJECT_RE = re.compile(r"^[A-Za-z0-9._:-]+$")
BQ_DATASET_RE = re.compile(r"^[A-Za-z0-9_]+$")

SQL_TO_BQ_TYPE: dict[str, str] = {
    "TEXT": "STRING",
    "DOUBLE PRECISION": "FLOAT64",
    "BOOLEAN": "BOOL",
    "TIMESTAMPTZ": "TIMESTAMP",
    "DATE": "DATE",
    "JSONB": "STRING",
}

BQ_TABLE_SCHEMAS: dict[str, tuple[str, list[tuple[str, str]]]] = {
    "issues": (
        "issue_id",
        [
            ("issue_id", "STRING"),
            ("issue_key", "STRING"),
            ("project_key", "STRING"),
            ("project_name", "STRING"),
            ("issue_type", "STRING"),
            ("is_subtask", "BOOL"),
            ("status_name", "STRING"),
            ("status_category", "STRING"),
            ("priority_name", "STRING"),
            ("resolution_name", "STRING"),
            ("summary", "STRING"),
            ("description_text", "STRING"),
            ("assignee_account_id", "STRING"),
            ("assignee_display_name", "STRING"),
            ("reporter_account_id", "STRING"),
            ("reporter_display_name", "STRING"),
            ("parent_key", "STRING"),
            ("sprint_id", "STRING"),
            ("due_date", "STRING"),
            ("labels_json", "STRING"),
            ("custom_fields_json", "STRING"),
            ("created_at", "TIMESTAMP"),
            ("updated_at", "TIMESTAMP"),
            ("resolved_at", "TIMESTAMP"),
            ("synced_at", "TIMESTAMP"),
        ],
    ),
    "issue_field_history": (
        "history_id",
        [
            ("history_id", "STRING"),
            ("issue_id", "STRING"),
            ("issue_key", "STRING"),
            ("field_id", "STRING"),
            ("field_name", "STRING"),
            ("from_value", "STRING"),
            ("from_string", "STRING"),
            ("to_value", "STRING"),
            ("to_string", "STRING"),
            ("author_account_id", "STRING"),
            ("author_display_name", "STRING"),
            ("changed_at", "TIMESTAMP"),
            ("is_initial_state", "BOOL"),
            ("synced_at", "TIMESTAMP"),
        ],
    ),
    "sprints": (
        "sprint_id",
        [
            ("sprint_id", "STRING"),
            ("name", "STRING"),
            ("state", "STRING"),
            ("board_id", "STRING"),
            ("goal", "STRING"),
            ("start_date", "TIMESTAMP"),
            ("end_date", "TIMESTAMP"),
            ("complete_date", "TIMESTAMP"),
            ("synced_at", "TIMESTAMP"),
        ],
    ),
    "worklogs": (
        "worklog_id",
        [
            ("worklog_id", "STRING"),
            ("issue_id", "STRING"),
            ("issue_key", "STRING"),
            ("author_account_id", "STRING"),
            ("author_display_name", "STRING"),
            ("time_spent_seconds", "INT64"),
            ("comment_text", "STRING"),
            ("started_at", "TIMESTAMP"),
            ("updated_at", "TIMESTAMP"),
            ("synced_at", "TIMESTAMP"),
        ],
    ),
    "custom_fields": (
        "field_id",
        [
            ("field_id", "STRING"),
            ("name", "STRING"),
            ("schema_type", "STRING"),
            ("schema_custom", "STRING"),
            ("is_array", "BOOL"),
            ("synced_at", "TIMESTAMP"),
        ],
    ),
    "jsm_sla_cycles": (
        "sla_cycle_id",
        [
            ("sla_cycle_id", "STRING"),
            ("issue_id", "STRING"),
            ("issue_key", "STRING"),
            ("sla_name", "STRING"),
            ("is_completed", "BOOL"),
            ("breached", "BOOL"),
            ("paused", "BOOL"),
            ("elapsed_millis", "INT64"),
            ("goal_millis", "INT64"),
            ("start_time", "TIMESTAMP"),
            ("stop_time", "TIMESTAMP"),
            ("synced_at", "TIMESTAMP"),
        ],
    ),
}

STATE_SCHEMA = [
    bigquery.SchemaField("source_key", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("watermark_utc", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_run_issues", "INT64", mode="REQUIRED"),
]


def _serialize_bq_row(row: dict[str, Any], schema_fields: list[bigquery.SchemaField]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for sf in schema_fields:
        val = row.get(sf.name)
        if isinstance(val, datetime):
            out[sf.name] = val.astimezone(timezone.utc).isoformat()
        elif val is not None and sf.field_type == "STRING" and not isinstance(val, str):
            out[sf.name] = str(val)
        else:
            out[sf.name] = val
    return out


class BigQueryDestination:
    """Idempotent BigQuery destination using staging load + MERGE and schema evolution."""

    def __init__(
        self,
        project_id: str,
        dataset_id: str,
        location: str = "US",
        client: bigquery.Client | None = None,
    ) -> None:
        if not BQ_PROJECT_RE.match(project_id):
            raise ValueError(f"Invalid BigQuery project_id '{project_id}'.")
        if not BQ_DATASET_RE.match(dataset_id):
            raise ValueError(f"Invalid BigQuery dataset_id '{dataset_id}'.")
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.location = location
        self.client = client or bigquery.Client(project=project_id, location=location)
        self.ensure_schema()

    def _table_id(self, table_name: str) -> str:
        return f"{self.project_id}.{self.dataset_id}.{table_name}"

    def ensure_schema(self) -> None:
        dataset_ref = bigquery.Dataset(f"{self.project_id}.{self.dataset_id}")
        dataset_ref.location = self.location
        self.client.create_dataset(dataset_ref, exists_ok=True)

        for table_name, (_, cols) in BQ_TABLE_SCHEMAS.items():
            schema = [bigquery.SchemaField(name, ftype) for name, ftype in cols]
            tbl = bigquery.Table(self._table_id(table_name), schema=schema)
            self.client.create_table(tbl, exists_ok=True)

        state_tbl = bigquery.Table(self._table_id("_jirapipe_state"), schema=STATE_SCHEMA)
        self.client.create_table(state_tbl, exists_ok=True)

    def evolve_customfield_columns(self, customfield_types: dict[str, str]) -> list[bigquery.SchemaField]:
        issues_table = self.client.get_table(self._table_id("issues"))
        existing_names = {f.name for f in issues_table.schema}
        new_schema = list(issues_table.schema)
        added: list[bigquery.SchemaField] = []

        for col_name, sql_type in sorted(customfield_types.items()):
            if not CUSTOMFIELD_COL_RE.match(col_name):
                raise ValueError(f"Unsafe customfield column name '{col_name}'.")
            if col_name not in existing_names:
                bq_type = SQL_TO_BQ_TYPE.get(sql_type, "STRING")
                sf = bigquery.SchemaField(col_name, bq_type)
                new_schema.append(sf)
                added.append(sf)

        if added:
            issues_table.schema = new_schema
            self.client.update_table(issues_table, ["schema"])
        return new_schema

    def get_watermark(self, source_key: str) -> datetime | None:
        sql = f"""
            SELECT watermark_utc
            FROM `{self._table_id("_jirapipe_state")}`
            WHERE source_key = @source_key
            LIMIT 1
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("source_key", "STRING", source_key)]
        )
        rows = list(self.client.query(sql, job_config=job_config).result())
        if not rows:
            return None
        val = rows[0]["watermark_utc"]
        if isinstance(val, datetime):
            return val.astimezone(timezone.utc) if val.tzinfo else val.replace(tzinfo=timezone.utc)
        return parse_jira_timestamp(str(val))

    def save_watermark(self, source_key: str, watermark_utc: datetime, synced_issues: int) -> None:
        now_iso = datetime.now(timezone.utc).isoformat()
        wm_iso = watermark_utc.astimezone(timezone.utc).isoformat()
        row = {
            "source_key": source_key,
            "watermark_utc": wm_iso,
            "updated_at": now_iso,
            "last_run_issues": synced_issues,
        }
        self._merge_rows("_jirapipe_state", "source_key", STATE_SCHEMA, [row])

    def _merge_rows(
        self,
        table_name: str,
        pk: str,
        schema_fields: list[bigquery.SchemaField],
        rows: list[dict[str, Any]],
    ) -> int:
        if not rows:
            return 0
        deduped_by_pk: dict[str, dict[str, Any]] = {}
        passthrough: list[dict[str, Any]] = []
        for row in rows:
            key = row.get(pk)
            if key is None or key == "":
                passthrough.append(row)
            else:
                deduped_by_pk[str(key)] = row
        deduped_rows = list(deduped_by_pk.values()) + passthrough

        target_id = self._table_id(table_name)
        staging_id = f"{target_id}__stg_{uuid.uuid4().hex[:10]}"
        staging_tbl = bigquery.Table(staging_id, schema=schema_fields)
        self.client.create_table(staging_tbl, exists_ok=True)
        try:
            payload = [_serialize_bq_row(r, schema_fields) for r in deduped_rows]
            job_cfg = bigquery.LoadJobConfig(schema=schema_fields)
            self.client.load_table_from_json(payload, staging_id, job_config=job_cfg).result()

            cols = [sf.name for sf in schema_fields]
            non_pk = [c for c in cols if c != pk]
            update_clause = ", ".join(f"T.`{c}` = S.`{c}`" for c in non_pk)
            insert_cols = ", ".join(f"`{c}`" for c in cols)
            insert_vals = ", ".join(f"S.`{c}`" for c in cols)
            merge_sql = (
                f"MERGE `{target_id}` T USING `{staging_id}` S ON T.`{pk}` = S.`{pk}` "
                f"WHEN MATCHED THEN UPDATE SET {update_clause} "
                f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
            )
            self.client.query(merge_sql).result()
        finally:
            self.client.delete_table(staging_id, not_found_ok=True)
        return len(deduped_rows)

    def write_batch(self, batch: SyncBatch) -> dict[str, int]:
        counts: dict[str, int] = {}
        issues_schema = self.evolve_customfield_columns(batch.customfield_types)
        if not issues_schema:
            issues_schema = self.client.get_table(self._table_id("issues")).schema

        if batch.issues:
            counts["issues"] = self._merge_rows("issues", "issue_id", list(issues_schema), batch.issues)

        for table_name, (pk, cols) in BQ_TABLE_SCHEMAS.items():
            if table_name == "issues":
                continue
            rows = getattr(batch, table_name, [])
            if rows:
                schema = [bigquery.SchemaField(name, ftype) for name, ftype in cols]
                counts[table_name] = self._merge_rows(table_name, pk, schema, rows)

        return counts
