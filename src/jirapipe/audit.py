"""Local trailing-30-day Jira Cloud audit estimator (free mode, zero outbound phone-home)."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from typing import Any

from jirapipe.jira_client import JiraClient


@dataclass
class AuditReport:
    site_url: str
    projects: list[str]
    active_issues_30d: int
    changelog_events_30d: int
    changelog_field_items_30d: int
    worklogs_30d: int
    custom_fields_count: int
    active_users_estimate: int
    estimated_monthly_mar: int
    estimated_fivetran_monthly_usd: float
    estimated_alphaserve_yearly_usd: int
    recommended_jirapipe_tier: str
    recommended_jirapipe_monthly_usd: int


def estimate_alpha_serve_yearly_usd(user_count: int) -> int:
    """Estimate Alpha Serve BigQuery/SQL Connector for Jira Cloud annual tier."""
    if user_count <= 10:
        return 0
    if user_count <= 50:
        return 1440
    if user_count <= 100:
        return 2640
    if user_count <= 250:
        return 4920
    if user_count <= 500:
        return 7800
    return 10800


def estimate_fivetran_monthly_usd(estimated_mar: int) -> float:
    """Estimate Fivetran monthly spend (Free Plan covers up to 500,000 MAR/mo at $0)."""
    if estimated_mar <= 500_000:
        return 0.0
    if estimated_mar <= 5_000_000:
        return round(estimated_mar * 0.0005, 2)
    return round(2500.0 + (estimated_mar - 5_000_000) * 0.00035, 2)


def recommend_jirapipe_tier(issue_count_30d: int) -> tuple[str, int]:
    if issue_count_30d <= 50_000:
        return ("starter", 49)
    if issue_count_30d <= 250_000:
        return ("team", 119)
    return ("scale", 249)


def run_audit(
    client: JiraClient,
    projects: list[str] | None = None,
) -> AuditReport:
    """Inspect trailing-30-day Jira Cloud activity and estimate MAR / connector spend."""
    fields_meta = client.get_fields()
    custom_fields_count = sum(
        1 for f in fields_meta if str(f.get("id") or "").startswith("customfield_")
    )
    active_users = client.get_active_user_count_estimate()

    proj_list = [p.strip() for p in (projects or []) if p.strip()]
    if proj_list:
        joined = ", ".join(proj_list)
        jql = f"project in ({joined}) AND updated >= -30d ORDER BY updated ASC"
    else:
        jql = "updated >= -30d ORDER BY updated ASC"

    issues_count = 0
    changelog_events = 0
    changelog_items = 0
    worklogs_count = 0

    for issue in client.iter_issues_jql(jql, expand_changelog=True, page_size=100):
        issues_count += 1
        key = str(issue.get("key") or "")
        histories = client.get_full_changelog(key, issue.get("changelog"))
        changelog_events += len(histories)
        for hist in histories:
            changelog_items += len(hist.get("items") or [])
        wl_obj = (issue.get("fields") or {}).get("worklog")
        if isinstance(wl_obj, dict):
            worklogs_count += int(wl_obj.get("total", len(wl_obj.get("worklogs") or [])))

    # Conservative Fivetran-style MAR: active issues + expanded field-history rows + worklogs.
    estimated_mar = issues_count + changelog_items + worklogs_count
    estimated_fivetran_usd = estimate_fivetran_monthly_usd(estimated_mar)

    alpha_yearly = estimate_alpha_serve_yearly_usd(active_users)
    rec_tier, rec_usd = recommend_jirapipe_tier(issues_count)

    return AuditReport(
        site_url=client.site_url,
        projects=proj_list,
        active_issues_30d=issues_count,
        changelog_events_30d=changelog_events,
        changelog_field_items_30d=changelog_items,
        worklogs_30d=worklogs_count,
        custom_fields_count=custom_fields_count,
        active_users_estimate=active_users,
        estimated_monthly_mar=estimated_mar,
        estimated_fivetran_monthly_usd=estimated_fivetran_usd,
        estimated_alphaserve_yearly_usd=alpha_yearly,
        recommended_jirapipe_tier=rec_tier,
        recommended_jirapipe_monthly_usd=rec_usd,
    )


def format_audit_report(report: AuditReport, as_json: bool = False) -> str:
    if as_json:
        return json.dumps(asdict(report), indent=2)
    scope = ", ".join(report.projects) if report.projects else "All Accessible Projects"
    if report.estimated_monthly_mar <= 500_000:
        fivetran_line = "  Est. Fivetran MAR Spend:  $0/mo (Fivetran Free Plan up to 500K MAR)"
    else:
        fivetran_line = (
            f"  Est. Fivetran MAR Spend:  ~${report.estimated_fivetran_monthly_usd:,.2f}/mo "
            "(est., scales per changelog update above 500K MAR)"
        )

    if report.active_users_estimate <= 10:
        alphaserve_line = "  Est. Alpha Serve Spend:   $0/yr (free on Atlassian Marketplace for 1-10 Jira users)"
    elif report.active_users_estimate > 500:
        alphaserve_line = (
            f"  Est. Alpha Serve Spend:   ~${report.estimated_alphaserve_yearly_usd:,}+/yr "
            f"(${report.estimated_alphaserve_yearly_usd / 12:,.0f}+/mo by Jira seat tier)"
        )
    else:
        alphaserve_line = (
            f"  Est. Alpha Serve Spend:   ~${report.estimated_alphaserve_yearly_usd:,}/yr "
            f"(${report.estimated_alphaserve_yearly_usd / 12:,.0f}/mo by Jira seat tier)"
        )

    lines = [
        "JiraPipe Local Audit (30-Day Activity & Cost Estimate)",
        f"  Site:                     {report.site_url}",
        f"  Scope:                    {scope}",
        f"  Active Issues (30d):      {report.active_issues_30d:,}",
        f"  Changelog Events (30d):   {report.changelog_events_30d:,}",
        f"  Field History Items:      {report.changelog_field_items_30d:,}",
        f"  Worklog Rows (30d):       {report.worklogs_30d:,}",
        f"  Custom Fields Detected:   {report.custom_fields_count:,}",
        f"  Active Jira Users (est.): {report.active_users_estimate:,}",
        "",
        "Cost Comparison (Zero-Egress Customer-VPC vs. Hosted Connectors):",
        f"  Est. Monthly Active Rows: {report.estimated_monthly_mar:,} MAR",
        fivetran_line,
        alphaserve_line,
        f"  JiraPipe Flat VPC Runner: ${report.recommended_jirapipe_monthly_usd}/mo ({report.recommended_jirapipe_tier} tier, $0/MAR, unlimited seats)",
    ]
    return "\n".join(lines)
