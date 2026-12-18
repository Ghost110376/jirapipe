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


def _resolve_jira_auth(
    site_url: str | None,
    email: str | None,
    api_token: str | None,
    auth_mode: str = "basic",
) -> tuple[str, str, str]:
    s = (site_url or os.getenv("JIRA_SITE_URL") or "").strip()
    e = (email or os.getenv("JIRA_EMAIL") or os.getenv("FORGE_EMAIL") or "").strip()
    t = (api_token or os.getenv("JIRA_API_TOKEN") or os.getenv("FORGE_API_TOKEN") or "").strip()
    if not s or not t or (auth_mode == "basic" and not e):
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
@click.option("--cloud-id", envvar="JIRA_CLOUD_ID", default=None, help="Atlassian Cloud ID for scoped API routing")
@click.option("--scoped-token", is_flag=True, help="Route requests via api.atlassian.com/ex/jira/{cloudId}")
@click.option("--auth-mode", type=click.Choice(["basic", "bearer"]), default="basic", help="Jira HTTP auth scheme")
@click.option("--projects", default="", help="Comma-separated Jira project keys (default: all accessible)")
@click.option("--json-output", "as_json", is_flag=True, help="Emit JSON output")
@click.option("--log-http-hosts", is_flag=True, help="Print unique HTTP hosts contacted (egress audit)")
def audit(
    site_url: str | None,
    email: str | None,
    api_token: str | None,
    cloud_id: str | None,
    scoped_token: bool,
    auth_mode: str,
    projects: str,
    as_json: bool,
    log_http_hosts: bool,
) -> None:
    """Estimate trailing-30-day Jira MAR and connector costs locally (free)."""
    s, e, t = _resolve_jira_auth(site_url, email, api_token, auth_mode=auth_mode)
    proj_list = [p.strip() for p in projects.split(",") if p.strip()]
    with JiraClient(s, e, t, cloud_id=cloud_id, scoped_token=scoped_token, auth_mode=auth_mode) as client:
        report = run_audit(client, projects=proj_list or None)
        hosts = sorted(client.contacted_hosts)
    click.echo(format_audit_report(report, as_json=as_json))
    if log_http_hosts:
        click.echo(f"[JiraPipe] Contacted Jira HTTP hosts: {', '.join(hosts) or 'none'}", err=True)


@main.command()
@click.option("--site-url", envvar="JIRA_SITE_URL", help="Jira Cloud base URL")
@click.option("--email", help="Atlassian account email")
@click.option("--api-token", help="Atlassian API token")
@click.option("--cloud-id", envvar="JIRA_CLOUD_ID", default=None, help="Atlassian Cloud ID for scoped tokens")
@click.option("--scoped-token", is_flag=True, help="Route requests via api.atlassian.com/ex/jira/{cloudId}")
@click.option("--auth-mode", type=click.Choice(["basic", "bearer"]), default="basic", help="Jira HTTP auth scheme")
@click.option("--projects", default="", help="Comma-separated Jira project keys (e.g. SCRUM,ENG)")
@click.option("--jql", "jql_filter", default=None, help="Optional extra JQL filter clause")
@click.option("--since-days", type=int, default=None, help="Initial backfill lookback window in days (e.g. 14)")
@click.option(
    "--dest",
    type=click.Choice(["parquet", "s3", "postgres", "bigquery", "snowflake"]),
    required=True,
)
@click.option("--output-dir", default="./out", help="Output directory for --dest parquet")
@click.option("--partition-by-project", is_flag=True, help="Partition Parquet issues by project=<KEY>")
@click.option("--s3-uri", envvar="JIRAPIPE_S3_URI", help="Target S3 URI for --dest s3 (s3://bucket/prefix)")
@click.option("--s3-endpoint-url", envvar="S3_ENDPOINT_URL", help="Optional custom S3 endpoint (R2/MinIO)")
@click.option("--aws-region", envvar="AWS_REGION", help="Optional AWS region for --dest s3")
@click.option("--postgres-dsn", envvar="POSTGRES_DSN", help="PostgreSQL DSN for --dest postgres")
@click.option("--pg-schema", default="public", help="PostgreSQL target schema")
@click.option("--bq-project", envvar="BQ_PROJECT", help="GCP project ID for --dest bigquery")
@click.option("--bq-dataset", envvar="BQ_DATASET", default="jirapipe", help="BigQuery dataset ID")
@click.option("--bq-location", default="US", help="BigQuery dataset location")
@click.option("--sf-account", envvar="SNOWFLAKE_ACCOUNT", help="Snowflake account identifier")
@click.option("--sf-user", envvar="SNOWFLAKE_USER", help="Snowflake username")
@click.option("--sf-password", envvar="SNOWFLAKE_PASSWORD", help="Snowflake password (if not using RSA key)")
@click.option("--sf-private-key-path", envvar="SNOWFLAKE_PRIVATE_KEY_PATH", help="Path to PEM RSA private key")
@click.option("--sf-private-key-passphrase", envvar="SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", help="RSA key passphrase")
@click.option("--sf-warehouse", envvar="SNOWFLAKE_WAREHOUSE", help="Snowflake virtual warehouse")
@click.option("--sf-database", envvar="SNOWFLAKE_DATABASE", help="Snowflake database")
@click.option("--sf-schema", envvar="SNOWFLAKE_SCHEMA", default="PUBLIC", help="Snowflake schema")
@click.option("--sf-role", envvar="SNOWFLAKE_ROLE", help="Optional Snowflake role")
@click.option("--license-key", envvar="JIRAPIPE_LICENSE_KEY", default=None, help="Offline Ed25519 license key")
@click.option("--full-refresh", is_flag=True, help="Ignore saved watermark and re-sync from scratch")
@click.option("--include-jsm-slas", is_flag=True, help="Extract JSM SLA cycles")
@click.option("--log-http-hosts", is_flag=True, help="Include contacted Jira HTTP hosts in output")
def sync(
    site_url: str | None,
    email: str | None,
    api_token: str | None,
    cloud_id: str | None,
    scoped_token: bool,
    auth_mode: str,
    projects: str,
    jql_filter: str | None,
    since_days: int | None,
    dest: str,
    output_dir: str,
    partition_by_project: bool,
    s3_uri: str | None,
    s3_endpoint_url: str | None,
    aws_region: str | None,
    postgres_dsn: str | None,
    pg_schema: str,
    bq_project: str | None,
    bq_dataset: str,
    bq_location: str,
    sf_account: str | None,
    sf_user: str | None,
    sf_password: str | None,
    sf_private_key_path: str | None,
    sf_private_key_passphrase: str | None,
    sf_warehouse: str | None,
    sf_database: str | None,
    sf_schema: str,
    sf_role: str | None,
    license_key: str | None,
    full_refresh: bool,
    include_jsm_slas: bool,
    log_http_hosts: bool,
) -> None:
    """Incrementally sync Jira & JSM Cloud into Parquet, S3/R2, Postgres, BigQuery, or Snowflake."""
    s, e, t = _resolve_jira_auth(site_url, email, api_token, auth_mode=auth_mode)
    try:
        entitlements = verify_license_key(license_key, site_url=s)
    except LicenseError as exc:
        raise click.ClickException(str(exc)) from exc

    if dest not in entitlements.allowed_destinations:
        raise click.ClickException(
            f"Destination '{dest}' requires a Team or Scale license "
            f"(your '{entitlements.tier}' tier supports: {', '.join(entitlements.allowed_destinations)}). "
            "Free Sandbox supports all destinations up to 1,500 issues."
        )

    if entitlements.tier == "free":
        click.echo(
            f"[JiraPipe] Running in 'free' sandbox (all 6 tables + all destinations unlocked, max {entitlements.max_issues:,} issues).",
            err=True,
        )
    if entitlements.days_until_expiry is not None and entitlements.days_until_expiry <= 7:
        click.echo(
            f"[JiraPipe] WARNING: License expires in {entitlements.days_until_expiry} day(s) on {entitlements.expires_at}.",
            err=True,
        )

    proj_list = [p.strip() for p in projects.split(",") if p.strip()]

    with JiraClient(
        s,
        e,
        t,
        cloud_id=cloud_id,
        scoped_token=scoped_token,
        auth_mode=auth_mode,
    ) as client:
        if dest == "parquet":
            destination = ParquetDestination(
                output_dir,
                partition_issues_by_project=partition_by_project,
                deferred_compaction=True,
            )
            result = run_sync(
                client,
                destination,
                entitlements,
                projects=proj_list or None,
                full_refresh=full_refresh,
                include_jsm_slas=include_jsm_slas,
                jql_filter=jql_filter,
                since_days=since_days,
            )
        elif dest == "s3":
            if not s3_uri:
                raise click.ClickException("--s3-uri or JIRAPIPE_S3_URI is required for --dest s3.")
            from jirapipe.destinations.s3_parquet import S3ParquetDestination

            s3_dest = S3ParquetDestination(
                s3_uri=s3_uri,
                partition_issues_by_project=partition_by_project,
                region=aws_region,
                endpoint_url=s3_endpoint_url,
            )
            result = run_sync(
                client,
                s3_dest,
                entitlements,
                projects=proj_list or None,
                full_refresh=full_refresh,
                include_jsm_slas=include_jsm_slas,
                jql_filter=jql_filter,
                since_days=since_days,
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
                    jql_filter=jql_filter,
                    since_days=since_days,
                )
        elif dest == "bigquery":
            if not bq_project:
                raise click.ClickException("--bq-project or BQ_PROJECT is required for --dest bigquery.")
            from jirapipe.destinations.bigquery import BigQueryDestination

            bq_dest = BigQueryDestination(
                project_id=bq_project,
                dataset_id=bq_dataset,
                location=bq_location,
                deferred_merge=True,
            )
            result = run_sync(
                client,
                bq_dest,
                entitlements,
                projects=proj_list or None,
                full_refresh=full_refresh,
                include_jsm_slas=include_jsm_slas,
                jql_filter=jql_filter,
                since_days=since_days,
            )
        else:
            if not sf_account or not sf_user or not sf_database:
                raise click.ClickException(
                    "--sf-account, --sf-user, and --sf-database are required for --dest snowflake."
                )
            from jirapipe.destinations.snowflake import SnowflakeDestination

            with SnowflakeDestination(
                account=sf_account,
                user=sf_user,
                database=sf_database,
                schema=sf_schema,
                warehouse=sf_warehouse,
                role=sf_role,
                password=sf_password,
                private_key_path=sf_private_key_path,
                private_key_passphrase=sf_private_key_passphrase,
                deferred_merge=True,
            ) as sf_dest:
                result = run_sync(
                    client,
                    sf_dest,
                    entitlements,
                    projects=proj_list or None,
                    full_refresh=full_refresh,
                    include_jsm_slas=include_jsm_slas,
                    jql_filter=jql_filter,
                    since_days=since_days,
                )
        hosts = sorted(client.contacted_hosts)

    summary: dict[str, object] = {
        "source_key": result.source_key,
        "tier": result.tier,
        "issues_fetched": result.issues_fetched,
        "truncated_by_tier_limit": result.truncated_by_tier_limit,
        "counts": result.counts,
        "watermark_utc": result.watermark_utc.isoformat() if result.watermark_utc else None,
        "license_expires_in_days": entitlements.days_until_expiry,
    }
    if log_http_hosts:
        summary["contacted_hosts"] = hosts
    click.echo(json.dumps(summary, indent=2))
    if result.truncated_by_tier_limit:
        click.echo(
            f"[JiraPipe] Stopped at {entitlements.tier} tier issue cap ({entitlements.max_issues:,}). "
            "Use --since-days or --projects/--jql to scope a sandbox test, or upgrade tier.",
            err=True,
        )
        sys.exit(2)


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
                "allowed_destinations": list(ent.allowed_destinations),
                "changelog_history": ent.changelog_history,
                "customfield_ddl": ent.customfield_ddl,
                "jsm_slas": ent.jsm_slas,
                "expires_at": ent.expires_at,
                "days_until_expiry": ent.days_until_expiry,
                "site": ent.site,
            },
            indent=2,
        )
    )
