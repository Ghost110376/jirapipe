from unittest.mock import MagicMock

import pytest

from jirapipe.destinations.postgres import PostgresDestination
from jirapipe.transform import transform_issue_batch


def test_postgres_evolve_ddl_and_idempotent_upsert(monkeypatch):
    executed: list[tuple[str, object]] = []

    class FakeCursor:
        def __init__(self):
            self._cols = [("issue_id", "text"), ("summary", "text")]

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, stmt, params=None):
            rendered = stmt.as_string(None) if hasattr(stmt, "as_string") else str(stmt)
            executed.append(("execute", rendered))
            if "information_schema.columns" in rendered:
                return
            if "ADD COLUMN IF NOT EXISTS" in rendered:
                return

        def executemany(self, stmt, values):
            rendered = stmt.as_string(None) if hasattr(stmt, "as_string") else str(stmt)
            executed.append(("executemany", (rendered, len(values))))

        def fetchall(self):
            return list(self._cols)

        def fetchone(self):
            return None

    class FakeConn:
        def cursor(self):
            return FakeCursor()

        def commit(self):
            executed.append(("commit", None))

        def close(self):
            pass

    monkeypatch.setattr("jirapipe.destinations.postgres.psycopg.connect", lambda dsn: FakeConn())

    dest = PostgresDestination("postgresql://localhost/test")
    fields_meta = [{"id": "customfield_10099", "name": "ARR", "custom": True, "schema": {"type": "number"}}]
    batch = transform_issue_batch(
        [
            {
                "issue": {
                    "id": "1",
                    "key": "ENG-1",
                    "fields": {
                        "created": "2026-12-01T00:00:00Z",
                        "updated": "2026-12-02T00:00:00Z",
                        "project": {"key": "ENG", "name": "Eng"},
                        "issuetype": {"id": "1", "name": "Task", "subtask": False},
                        "status": {"id": "1", "name": "To Do"},
                        "summary": "PG test",
                        "customfield_10099": 1200,
                    },
                },
                "histories": [],
                "worklogs": [],
                "slas": [],
            }
        ],
        fields_meta,
    )

    # First verify unsafe column name validation
    with pytest.raises(ValueError, match="Unsafe customfield"):
        dest.evolve_customfield_columns({"customfield_1; DROP TABLE issues": "TEXT"})

    # Make get_existing_columns return the new column after DDL runs
    calls = {"n": 0}

    def fake_existing(_table):
        calls["n"] += 1
        if calls["n"] == 1:
            return {"issue_id": "TEXT", "summary": "TEXT"}
        return {"issue_id": "TEXT", "summary": "TEXT", "customfield_10099": "DOUBLE PRECISION"}

    dest.get_existing_columns = fake_existing  # type: ignore[method-assign]
    counts = dest.write_batch(batch)
    assert counts["issues"] == 1

    ddl_stmts = [sql_txt for op, sql_txt in executed if op == "execute" and "ADD COLUMN IF NOT EXISTS" in str(sql_txt)]
    assert any("customfield_10099" in s and "DOUBLE PRECISION" in s for s in ddl_stmts)

    upsert_stmts = [val[0] for op, val in executed if op == "executemany" and "ON CONFLICT" in val[0]]
    assert any('"customfield_10099"' in s for s in upsert_stmts)


def test_postgres_widens_narrower_customfield_columns_to_text(monkeypatch):
    executed: list[str] = []

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, stmt, params=None):
            rendered = stmt.as_string(None) if hasattr(stmt, "as_string") else str(stmt)
            executed.append(rendered)

        def fetchall(self):
            return []

        def fetchone(self):
            return None

    class FakeConn:
        def cursor(self):
            return FakeCursor()

        def commit(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr("jirapipe.destinations.postgres.psycopg.connect", lambda dsn: FakeConn())
    dest = PostgresDestination("postgresql://localhost/test")
    dest.get_existing_columns = lambda _table: {  # type: ignore[method-assign]
        "issue_id": "TEXT",
        "customfield_10099": "DOUBLE PRECISION",
        "customfield_10100": "BOOLEAN",
        "customfield_10101": "DATE",
        "customfield_10102": "TIMESTAMP WITH TIME ZONE",
    }

    changed = dest.evolve_customfield_columns(
        {
            "customfield_10099": "TEXT",
            "customfield_10100": "TEXT",
            "customfield_10101": "TEXT",
            "customfield_10102": "TEXT",
        }
    )
    assert changed == [
        "customfield_10099",
        "customfield_10100",
        "customfield_10101",
        "customfield_10102",
    ]
    alter_stmts = [s for s in executed if "ALTER COLUMN" in s and "TYPE TEXT USING" in s]
    assert len(alter_stmts) == 4
    assert any('"customfield_10099" TYPE TEXT USING "customfield_10099"::TEXT' in s for s in alter_stmts)
    assert any('"customfield_10102" TYPE TEXT USING "customfield_10102"::TEXT' in s for s in alter_stmts)
