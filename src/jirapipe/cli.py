"""JiraPipe CLI entrypoint (audit, sync, license-info)."""

from __future__ import annotations

import json
import os
import sys

import click

from jirapipe.audit import format_audit_report, run_audit
from jirapipe.destinations.parquet import ParquetDestination
from jirapipe.destinations.postgres import PostgresDestination
from jirapipe.jira_client import JiraClient
from jirapipe.license import LicenseError, verify_license_key
from jirapipe.pipeline import run_sync


def _resolve_jira_auth(site_url: str | None, email: str | None, api_token: str | None) -> tuple[str, str, str]:
    s = (site_url or os.getenv("JIRA_SITE_URL") or "").strip()
    e = (email or os.getenv("JIRA_EMAIL") or os.getenv("FORGE_EMAIL") or "").strip()
    t = (api_token or os.getenv("JIRA_API_TOKEN") or os.getenv("FORGE_API_TOKEN") or "").strip()
    if not s or not e or not t:
        raise click.ClickException(
            "Missing Jira credentials. Provide --site-url, --email, --api-token "
            "or set JIRA_SITE_URL, JIRA_EMAIL, JIRA_API_TOKEN."
        )
    return s, e, t


@click.group()
def main() -> None:
    """JiraPipe: Zero-egress Customer-VPC Jira & JSM Cloud sync runner."""


@main.command()
@click.option("--site-url", envvar="JIRA_SITE_URL", help="Jira Cloud base URL (e.g. https://org.atlassian.net)")
@click.option("--email", help="Atlassian account email (or JIRA_EMAIL / FORGE_EMAIL)")
@click.option("--api-token", help="Atlassian API token (or JIRA_API_TOKEN / FORGE_API_TOKEN)")
@click.option("--projects", default="", help="Comma-separated Jira project keys (default: all accessible)")
@click.option("--json-output", "as_json", is_flag=True, help="Emit JSON output")
def audit(
    site_url: str | None,
    email: str | None,
    api_token: str | None,
    projects: str,
    as_json: bool,
) -> None:
    """Estimate trailing-30-day Jira MAR and connector costs locally (free)."""
    s, e, t = _resolve_jira_auth(site_url, email, api_token)
    proj_list = [p.strip() for p in projects.split(",") if p.strip()]
    with JiraClient(s, e, t) as client:
        report = run_audit(client, projects=proj_list or None)
    click.echo(format_audit_report(report, as_json=as_json))


@main.command()
@click.option("--site-url", envvar="JIRA_SITE_URL", help="Jira Cloud base URL")
@click.option("--email", help="Atlassian account email")
@click.option("--api-token", help="Atlassian API token")
@click.option("--projects", default="", help="Comma-separated Jira project keys (e.g. SCRUM,ENG)")
@click.option("--dest", type=click.Choice(["parquet", "postgres", "bigquery"]), required=True)
@click.option("--output-dir", default="./out", help="Output directory for --dest parquet")
@click.option("--partition-by-project", is_flag=True, help="Partition Parquet issues by project=<KEY>")
@click.option("--postgres-dsn", envvar="POSTGRES_DSN", help="PostgreSQL DSN for --dest postgres")
@click.option("--pg-schema", default="public", help="PostgreSQL target schema")
@click.option("--bq-project", envvar="BQ_PROJECT", help="GCP project ID for --dest bigquery")
@click.option("--bq-dataset", envvar="BQ_DATASET", default="jirapipe", help="BigQuery dataset ID")
@click.option("--bq-location", default="US", help="BigQuery dataset location")
@click.option("--license-key", envvar="JIRAPIPE_LICENSE_KEY", default=None, help="Offline Ed25519 license key")
@click.option("--full-refresh", is_flag=True, help="Ignore saved watermark and re-sync from scratch")
@click.option("--include-jsm-slas", is_flag=True, help="Extract JSM SLA cycles (Team/Scale tiers)")
def sync(
    site_url: str | None,
    email: str | None,
    api_token: str | None,
    projects: str,
    dest: str,
    output_dir: str,
    partition_by_project: bool,
    postgres_dsn: str | None,
    pg_schema: str,
    bq_project: str | None,
    bq_dataset: str,
    bq_location: str,
    license_key: str | None,
    full_refresh: bool,
    include_jsm_slas: bool,
) -> None:
    """Incrementally sync Jira & JSM Cloud into Parquet, Postgres, or BigQuery."""
    s, e, t = _resolve_jira_auth(site_url, email, api_token)
    try:
        entitlements = verify_license_key(license_key, site_url=s)
    except LicenseError as exc:
        raise click.ClickException(str(exc)) from exc

    if entitlements.tier in {"free", "starter"}:
        click.echo(
            f"[JiraPipe] Running in '{entitlements.tier}' tier (max {entitlements.max_issues:,} issues; "
            "changelog history, customfield_* DDL, and JSM SLAs require Team/Scale license).",
            err=True,
        )

    proj_list = [p.strip() for p in projects.split(",") if p.strip()]

    with JiraClient(s, e, t) as client:
        if dest == "parquet":
            destination = ParquetDestination(output_dir, partition_issues_by_project=partition_by_project)
            result = run_sync(
                client,
                destination,
                entitlements,
                projects=proj_list or None,
                full_refresh=full_refresh,
                include_jsm_slas=include_jsm_slas,
            )
        elif dest == "postgres":
            if not postgres_dsn:
                raise click.ClickException("--postgres-dsn or POSTGRES_DSN is required for --dest postgres.")
            with PostgresDestination(postgres_dsn, schema=pg_schema) as pg_dest:
                result = run_sync(
                    client,
                    pg_dest,
                    entitlements,
                    projects=proj_list or None,
                    full_refresh=full_refresh,
                    include_jsm_slas=include_jsm_slas,
                )
        else:
            if not bq_project:
                raise click.ClickException("--bq-project or BQ_PROJECT is required for --dest bigquery.")
            from jirapipe.destinations.bigquery import BigQueryDestination

            bq_dest = BigQueryDestination(project_id=bq_project, dataset_id=bq_dataset, location=bq_location)
            result = run_sync(
                client,
                bq_dest,
                entitlements,
                projects=proj_list or None,
                full_refresh=full_refresh,
                include_jsm_slas=include_jsm_slas,
            )

    summary = {
        "source_key": result.source_key,
        "tier": result.tier,
        "issues_fetched": result.issues_fetched,
        "truncated_by_tier_limit": result.truncated_by_tier_limit,
        "counts": result.counts,
        "watermark_utc": result.watermark_utc.isoformat() if result.watermark_utc else None,
    }
    click.echo(json.dumps(summary, indent=2))
    if result.truncated_by_tier_limit:
        click.echo(
            f"[JiraPipe] Stopped at {entitlements.tier} tier issue cap ({entitlements.max_issues:,}).",
            err=True,
        )


@main.command("license-info")
@click.option("--license-key", envvar="JIRAPIPE_LICENSE_KEY", default=None, help="License key to inspect")
@click.option("--site-url", envvar="JIRA_SITE_URL", default=None, help="Optional Jira site URL to validate binding")
def license_info(license_key: str | None, site_url: str | None) -> None:
    """Verify and inspect an offline JiraPipe Ed25519 license key."""
    try:
        ent = verify_license_key(license_key, site_url=site_url)
    except LicenseError as exc:
        click.echo(f"INVALID: {exc}", err=True)
        sys.exit(1)

    click.echo(
        json.dumps(
            {
                "tier": ent.tier,
                "org": ent.org,
                "max_issues": ent.max_issues,
                "changelog_history": ent.changelog_history,
                "customfield_ddl": ent.customfield_ddl,
                "jsm_slas": ent.jsm_slas,
                "expires_at": ent.expires_at,
                "site": ent.site,
            },
            indent=2,
        )
    )
