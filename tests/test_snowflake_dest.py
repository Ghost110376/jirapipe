from datetime import datetime, timezone

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from jirapipe.destinations.snowflake import SnowflakeDestination, load_snowflake_private_key_der
from jirapipe.transform import SyncBatch


class FakeSnowflakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.last_rows = []

    def execute(self, sql, params=None):
        self.conn.executed.append((sql.strip(), params))
        if "SELECT column_name" in sql:
            self.last_rows = []
        elif 'SELECT "watermark_utc"' in sql:
            self.last_rows = [(self.conn.watermark,)] if self.conn.watermark else []
        else:
            self.last_rows = []

    def executemany(self, sql, seq_of_params):
        self.conn.executemany_calls.append((sql.strip(), list(seq_of_params)))

    def fetchall(self):
        return self.last_rows

    def fetchone(self):
        return self.last_rows[0] if self.last_rows else None

    def close(self):
        pass


class FakeSnowflakeConn:
    def __init__(self):
        self.executed = []
        self.executemany_calls = []
        self.watermark = None

    def cursor(self):
        return FakeSnowflakeCursor(self)

    def close(self):
        pass


def test_load_snowflake_rsa_private_key(tmp_path):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem_path = tmp_path / "rsa_key.p8"
    pem_path.write_bytes(
        private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.BestAvailableEncryption(b"pass123"),
        )
    )
    der = load_snowflake_private_key_der(private_key_path=pem_path, passphrase="pass123")
    assert isinstance(der, bytes) and len(der) > 100


def test_snowflake_destination_deferred_merge_and_ddl():
    conn = FakeSnowflakeConn()
    dest = SnowflakeDestination(
        account="xy12345.us-east-1",
        user="JIRAPIPE",
        database="ANALYTICS",
        schema="JIRA",
        conn=conn,
        deferred_merge=True,
    )
    batch = SyncBatch(
        issues=[{"issue_id": "1", "issue_key": "ENG-1", "project_key": "ENG", "customfield_10100": 42.0}],
        customfield_types={"customfield_10100": "DOUBLE PRECISION"},
    )
    dest.write_batch(batch)
    assert not any("MERGE INTO" in sql for sql, _ in conn.executed)
    dest.finalize()

    sqls = [sql for sql, _ in conn.executed]
    assert any('ADD COLUMN IF NOT EXISTS "customfield_10100" DOUBLE' in s for s in sqls)
    assert any('MERGE INTO "ANALYTICS"."JIRA"."issues"' in s for s in sqls)

    wm = datetime(2026, 12, 10, 0, 0, tzinfo=timezone.utc)
    dest.save_watermark("site::ENG", wm, 1)
    all_sqls = [sql for sql, _ in conn.executed]
    assert any('MERGE INTO "ANALYTICS"."JIRA"."_jirapipe_state"' in s for s in all_sqls)
