"""Incremental Jira & JSM Cloud sync orchestrator."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Protocol
from zoneinfo import ZoneInfo

from jirapipe.jira_client import JiraClient
from jirapipe.license import LicenseEntitlements
from jirapipe.transform import SyncBatch, transform_issue_batch


class SyncDestination(Protocol):
    def get_watermark(self, source_key: str) -> datetime | None: ...
    def save_watermark(self, source_key: str, watermark_utc: datetime, synced_issues: int) -> None: ...
    def write_batch(self, batch: SyncBatch) -> dict[str, int]: ...


@dataclass
class SyncResult:
    source_key: str
    tier: str
    issues_fetched: int
    truncated_by_tier_limit: bool
    counts: dict[str, int]
    watermark_utc: datetime | None


def format_jql_watermark(watermark_utc: datetime, tz_name: str, overlap_minutes: int = 5) -> str:
    """Format a UTC watermark minus overlap buffer into Jira JQL 'YYYY-MM-DD HH:MM' in user TZ."""
    shifted_utc = watermark_utc.astimezone(timezone.utc) - timedelta(minutes=overlap_minutes)
    try:
        tz = ZoneInfo(tz_name)
    except Exception:
        tz = timezone.utc
    local_dt = shifted_utc.astimezone(tz)
    return local_dt.strftime("%Y-%m-%d %H:%M")


def build_incremental_jql(
    projects: list[str] | None,
    watermark_utc: datetime | None,
    tz_name: str,
) -> str:
    clauses: list[str] = []
    proj_list = [p.strip() for p in (projects or []) if p.strip()]
    if proj_list:
        clauses.append(f"project in ({', '.join(proj_list)})")
    if watermark_utc is not None:
        since_str = format_jql_watermark(watermark_utc, tz_name)
        clauses.append(f'updated >= "{since_str}"')
    else:
        # Jira Cloud /rest/api/3/search/jql rejects unbounded queries without filters.
        clauses.append('updated >= "1970-01-01 00:00"')
    return f"{' AND '.join(clauses)} ORDER BY updated ASC"


def run_sync(
    client: JiraClient,
    destination: SyncDestination,
    entitlements: LicenseEntitlements,
    projects: list[str] | None = None,
    full_refresh: bool = False,
    include_jsm_slas: bool = False,
    batch_size: int = 100,
) -> SyncResult:
    """Run an incremental (or full) Jira Cloud sync respecting license entitlements."""
    proj_list = sorted({p.strip() for p in (projects or []) if p.strip()})
    source_key = f"{client.site_url.rstrip('/')}::{','.join(proj_list) or 'ALL'}"

    watermark = None if full_refresh else destination.get_watermark(source_key)
    tz_name = client.get_myself_timezone()
    fields_meta = client.get_fields()
    jql = build_incremental_jql(proj_list, watermark, tz_name)

    want_history = entitlements.changelog_history
    want_ddl = entitlements.customfield_ddl
    want_slas = include_jsm_slas and entitlements.jsm_slas

    issues_fetched = 0
    truncated = False
    total_counts: dict[str, int] = {}
    max_updated: datetime | None = watermark
    buffer: list[dict] = []

    def flush(entries: list[dict]) -> None:
        nonlocal max_updated
        if not entries:
            return
        batch = transform_issue_batch(
            entries,
            fields_meta,
            include_changelog_history=want_history,
            include_customfield_ddl=want_ddl,
            include_jsm_slas=want_slas,
        )
        written = destination.write_batch(batch)
        for tbl, n in written.items():
            total_counts[tbl] = total_counts.get(tbl, 0) + n
        if batch.max_updated_utc and (max_updated is None or batch.max_updated_utc > max_updated):
            max_updated = batch.max_updated_utc

    for issue in client.iter_issues_jql(jql, expand_changelog=want_history, page_size=min(100, batch_size)):
        if entitlements.max_issues is not None and issues_fetched >= entitlements.max_issues:
            truncated = True
            break

        issues_fetched += 1
        key = str(issue.get("key") or "")
        histories = (
            client.get_full_changelog(key, issue.get("changelog")) if want_history else []
        )
        wl_obj = (issue.get("fields") or {}).get("worklog")
        worklogs = client.get_full_worklogs(key, wl_obj if isinstance(wl_obj, dict) else None)
        slas = client.get_jsm_slas(key) if want_slas else []

        buffer.append(
            {
                "issue": issue,
                "histories": histories,
                "worklogs": worklogs,
                "slas": slas,
            }
        )
        if len(buffer) >= batch_size:
            flush(buffer)
            buffer.clear()

    if buffer:
        flush(buffer)
        buffer.clear()

    if max_updated is not None and issues_fetched > 0 and not truncated:
        destination.save_watermark(source_key, max_updated, issues_fetched)

    return SyncResult(
        source_key=source_key,
        tier=entitlements.tier,
        issues_fetched=issues_fetched,
        truncated_by_tier_limit=truncated,
        counts=total_counts,
        watermark_utc=watermark if truncated else max_updated,
    )
