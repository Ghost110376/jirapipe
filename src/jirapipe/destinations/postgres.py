"""Idempotent PostgreSQL destination with automatic customfield_* DDL column evolution."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import psycopg
from psycopg import sql

from jirapipe.transform import CUSTOMFIELD_COL_RE, SyncBatch

ALLOWED_SQL_TYPES = {"TEXT", "DOUBLE PRECISION", "BOOLEAN", "TIMESTAMPTZ", "DATE", "JSONB"}
NARROWER_PG_TYPES = {
    "DOUBLE PRECISION",
    "REAL",
    "INTEGER",
    "BIGINT",
    "NUMERIC",
    "BOOLEAN",
    "DATE",
    "TIMESTAMPTZ",
    "TIMESTAMP WITH TIME ZONE",
    "TIMESTAMP WITHOUT TIME ZONE",
}

BASE_ISSUE_COLUMNS: list[tuple[str, str]] = [
    ("issue_id", "TEXT PRIMARY KEY"),
    ("issue_key", "TEXT NOT NULL"),
    ("project_key", "TEXT NOT NULL"),
    ("project_name", "TEXT"),
    ("issue_type", "TEXT"),
    ("is_subtask", "BOOLEAN NOT NULL DEFAULT FALSE"),
    ("status_name", "TEXT"),
    ("status_category", "TEXT"),
    ("priority_name", "TEXT"),
    ("resolution_name", "TEXT"),
    ("summary", "TEXT"),
    ("description_text", "TEXT"),
    ("assignee_account_id", "TEXT"),
    ("assignee_display_name", "TEXT"),
    ("reporter_account_id", "TEXT"),
    ("reporter_display_name", "TEXT"),
    ("parent_key", "TEXT"),
    ("sprint_id", "TEXT"),
    ("due_date", "TEXT"),
    ("labels_json", "TEXT"),
    ("custom_fields_json", "TEXT"),
    ("created_at", "TIMESTAMPTZ"),
    ("updated_at", "TIMESTAMPTZ"),
    ("resolved_at", "TIMESTAMPTZ"),
    ("synced_at", "TIMESTAMPTZ NOT NULL"),
]

TABLE_DEFINITIONS: dict[str, tuple[str, list[tuple[str, str]]]] = {
    "issues": ("issue_id", BASE_ISSUE_COLUMNS),
    "issue_field_history": (
        "history_id",
        [
            ("history_id", "TEXT PRIMARY KEY"),
            ("issue_id", "TEXT NOT NULL"),
            ("issue_key", "TEXT NOT NULL"),
            ("field_id", "TEXT NOT NULL"),
            ("field_name", "TEXT"),
            ("from_value", "TEXT"),
            ("from_string", "TEXT"),
            ("to_value", "TEXT"),
            ("to_string", "TEXT"),
            ("author_account_id", "TEXT"),
            ("author_display_name", "TEXT"),
            ("changed_at", "TIMESTAMPTZ NOT NULL"),
            ("is_initial_state", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("synced_at", "TIMESTAMPTZ NOT NULL"),
        ],
    ),
    "sprints": (
        "sprint_id",
        [
            ("sprint_id", "TEXT PRIMARY KEY"),
            ("name", "TEXT NOT NULL"),
            ("state", "TEXT"),
            ("board_id", "TEXT"),
            ("goal", "TEXT"),
            ("start_date", "TIMESTAMPTZ"),
            ("end_date", "TIMESTAMPTZ"),
            ("complete_date", "TIMESTAMPTZ"),
            ("synced_at", "TIMESTAMPTZ NOT NULL"),
        ],
    ),
    "worklogs": (
        "worklog_id",
        [
            ("worklog_id", "TEXT PRIMARY KEY"),
            ("issue_id", "TEXT NOT NULL"),
            ("issue_key", "TEXT NOT NULL"),
            ("author_account_id", "TEXT"),
            ("author_display_name", "TEXT"),
            ("time_spent_seconds", "INTEGER NOT NULL DEFAULT 0"),
            ("comment_text", "TEXT"),
            ("started_at", "TIMESTAMPTZ"),
            ("updated_at", "TIMESTAMPTZ"),
            ("synced_at", "TIMESTAMPTZ NOT NULL"),
        ],
    ),
    "custom_fields": (
        "field_id",
        [
            ("field_id", "TEXT PRIMARY KEY"),
            ("name", "TEXT NOT NULL"),
            ("schema_type", "TEXT"),
            ("schema_custom", "TEXT"),
            ("is_array", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("synced_at", "TIMESTAMPTZ NOT NULL"),
        ],
    ),
    "jsm_sla_cycles": (
        "sla_cycle_id",
        [
            ("sla_cycle_id", "TEXT PRIMARY KEY"),
            ("issue_id", "TEXT NOT NULL"),
            ("issue_key", "TEXT NOT NULL"),
            ("sla_name", "TEXT NOT NULL"),
            ("is_completed", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("breached", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("paused", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("elapsed_millis", "BIGINT"),
            ("goal_millis", "BIGINT"),
            ("start_time", "TIMESTAMPTZ"),
            ("stop_time", "TIMESTAMPTZ"),
            ("synced_at", "TIMESTAMPTZ NOT NULL"),
        ],
    ),
}


class PostgresDestination:
    """Idempotent Postgres writer using psycopg v3 upserts and customfield_* DDL evolution."""

    def __init__(self, dsn: str, schema: str = "public") -> None:
        self.dsn = dsn
        self.schema = schema
        self._conn = psycopg.connect(dsn)
        self.ensure_schema()

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "PostgresDestination":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def ensure_schema(self) -> None:
        with self._conn.cursor() as cur:
            cur.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(self.schema))
            )
            for table_name, (_, cols) in TABLE_DEFINITIONS.items():
                col_defs = [sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(t)) for c, t in cols]
                cur.execute(
                    sql.SQL("CREATE TABLE IF NOT EXISTS {}.{} ({})").format(
                        sql.Identifier(self.schema),
                        sql.Identifier(table_name),
                        sql.SQL(", ").join(col_defs),
                    )
                )
            cur.execute(
                sql.SQL(
                    """
                    CREATE TABLE IF NOT EXISTS {}._jirapipe_state (
                        source_key TEXT PRIMARY KEY,
                        watermark_utc TIMESTAMPTZ NOT NULL,
                        updated_at TIMESTAMPTZ NOT NULL,
                        last_run_issues INTEGER NOT NULL DEFAULT 0
                    )
                    """
                ).format(sql.Identifier(self.schema))
            )
        self._conn.commit()

    def get_watermark(self, source_key: str) -> datetime | None:
        with self._conn.cursor() as cur:
            cur.execute(
                sql.SQL("SELECT watermark_utc FROM {}._jirapipe_state WHERE source_key = %s").format(
                    sql.Identifier(self.schema)
                ),
                (source_key,),
            )
            row = cur.fetchone()
            if not row or row[0] is None:
                return None
            dt = row[0]
            return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)

    def save_watermark(self, source_key: str, watermark_utc: datetime, synced_issues: int) -> None:
        now = datetime.now(timezone.utc)
        with self._conn.cursor() as cur:
            cur.execute(
                sql.SQL(
                    """
                    INSERT INTO {}._jirapipe_state (source_key, watermark_utc, updated_at, last_run_issues)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (source_key) DO UPDATE SET
                        watermark_utc = EXCLUDED.watermark_utc,
                        updated_at = EXCLUDED.updated_at,
                        last_run_issues = EXCLUDED.last_run_issues
                    """
                ).format(sql.Identifier(self.schema)),
                (source_key, watermark_utc.astimezone(timezone.utc), now, synced_issues),
            )
        self._conn.commit()

    def get_existing_columns(self, table_name: str) -> dict[str, str]:
        with self._conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name, data_type
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                """,
                (self.schema, table_name),
            )
            return {str(name): str(dtype).upper() for name, dtype in cur.fetchall()}

    def evolve_customfield_columns(self, customfield_types: dict[str, str]) -> list[str]:
        if not customfield_types:
            return []
        existing = self.get_existing_columns("issues")
        added: list[str] = []
        with self._conn.cursor() as cur:
            for col_name, sql_type in sorted(customfield_types.items()):
                if not CUSTOMFIELD_COL_RE.match(col_name):
                    raise ValueError(f"Unsafe customfield column name '{col_name}'.")
                if sql_type not in ALLOWED_SQL_TYPES:
                    sql_type = "TEXT"
                if col_name not in existing:
                    cur.execute(
                        sql.SQL("ALTER TABLE {}.issues ADD COLUMN IF NOT EXISTS {} {}").format(
                            sql.Identifier(self.schema),
                            sql.Identifier(col_name),
                            sql.SQL(sql_type),
                        )
                    )
                    added.append(col_name)
                elif sql_type == "TEXT" and existing[col_name] in NARROWER_PG_TYPES:
                    cur.execute(
                        sql.SQL("ALTER TABLE {}.issues ALTER COLUMN {} TYPE TEXT USING {}::TEXT").format(
                            sql.Identifier(self.schema),
                            sql.Identifier(col_name),
                            sql.Identifier(col_name),
                        )
                    )
                    added.append(col_name)
        if added:
            self._conn.commit()
        return added

    def _upsert_rows(
        self,
        table_name: str,
        pk: str,
        columns: list[str],
        rows: list[dict[str, Any]],
        col_types: dict[str, str] | None = None,
    ) -> int:
        if not rows:
            return 0
        non_pk = [c for c in columns if c != pk]
        col_idents = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
        placeholders = sql.SQL(", ").join(sql.Placeholder() for _ in columns)
        update_assignments = sql.SQL(", ").join(
            sql.SQL("{} = EXCLUDED.{}").format(sql.Identifier(c), sql.Identifier(c)) for c in non_pk
        )
        stmt = sql.SQL(
            "INSERT INTO {}.{} ({}) VALUES ({}) ON CONFLICT ({}) DO UPDATE SET {}"
        ).format(
            sql.Identifier(self.schema),
            sql.Identifier(table_name),
            col_idents,
            placeholders,
            sql.Identifier(pk),
            update_assignments,
        )

        values = []
        for row in rows:
            tup: list[Any] = []
            for col in columns:
                val = row.get(col)
                if val is not None and col_types and col_types.get(col) in {"TEXT", "CHARACTER VARYING"}:
                    if not isinstance(val, str):
                        val = str(val)
                tup.append(val)
            values.append(tuple(tup))

        with self._conn.cursor() as cur:
            cur.executemany(stmt, values)
        return len(rows)

    def write_batch(self, batch: SyncBatch) -> dict[str, int]:
        counts: dict[str, int] = {}
        self.evolve_customfield_columns(batch.customfield_types)
        existing_issue_cols = self.get_existing_columns("issues")

        if batch.issues:
            base_cols = [c for c, _ in BASE_ISSUE_COLUMNS]
            dyn_cols = sorted(
                {
                    k
                    for row in batch.issues
                    for k in row.keys()
                    if CUSTOMFIELD_COL_RE.match(k) and k in existing_issue_cols
                }
            )
            all_issue_cols = base_cols + dyn_cols
            counts["issues"] = self._upsert_rows(
                "issues",
                "issue_id",
                all_issue_cols,
                batch.issues,
                col_types=existing_issue_cols,
            )

        for table_name, (pk, col_defs) in TABLE_DEFINITIONS.items():
            if table_name == "issues":
                continue
            rows = getattr(batch, table_name, [])
            if rows:
                cols = [c for c, _ in col_defs]
                counts[table_name] = self._upsert_rows(table_name, pk, cols, rows)

        self._conn.commit()
        return counts
