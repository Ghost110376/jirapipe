import json
from datetime import datetime, timezone

import httpx
import respx
from click.testing import CliRunner

from jirapipe.cli import main
from jirapipe.destinations.parquet import ParquetDestination
from jirapipe.jira_client import JiraClient
from jirapipe.license import LicenseEntitlements
from jirapipe.pipeline import run_sync
from scripts.keygen import init_keys, sign_license


def test_run_sync_does_not_advance_watermark_when_truncated(tmp_path):
    with respx.mock(base_url="https://demo.atlassian.net", assert_all_called=False) as mock:
        mock.get("/rest/api/3/myself").mock(return_value=httpx.Response(200, json={"timeZone": "UTC"}))
        mock.get("/rest/api/3/field").mock(return_value=httpx.Response(200, json=[]))
        mock.post("/rest/api/3/search/jql").mock(
            return_value=httpx.Response(
                200,
                json={
                    "issues": [
                        {
                            "id": "1",
                            "key": "ENG-1",
                            "changelog": {"total": 0, "histories": []},
                            "fields": {
                                "created": "2026-12-01T00:00:00Z",
                                "updated": "2026-12-02T00:00:00Z",
                                "project": {"key": "ENG", "name": "Eng"},
                                "issuetype": {"id": "1", "name": "Task", "subtask": False},
                                "status": {"id": "1", "name": "To Do"},
                                "summary": "First",
                                "worklog": {"total": 0, "worklogs": []},
                            },
                        },
                        {
                            "id": "2",
                            "key": "ENG-2",
                            "fields": {
                                "created": "2026-12-01T00:00:00Z",
                                "updated": "2026-12-03T00:00:00Z",
                                "project": {"key": "ENG", "name": "Eng"},
                                "issuetype": {"id": "1", "name": "Task", "subtask": False},
                                "status": {"id": "1", "name": "To Do"},
                                "summary": "Second",
                                "worklog": {"total": 0, "worklogs": []},
                            },
                        },
                    ],
                    "isLast": True,
                },
            )
        )

        dest = ParquetDestination(tmp_path)
        prior_wm = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
        source_key = "https://demo.atlassian.net::ENG"
        dest.save_watermark(source_key, prior_wm, 0)

        entitlements = LicenseEntitlements(
            tier="free",
            org="Free / Community",
            max_issues=1,
            audit=True,
            changelog_history=False,
            customfield_ddl=False,
            jsm_slas=False,
        )

        with JiraClient("https://demo.atlassian.net", "bot@example.com", "tok") as client:
            result = run_sync(client, dest, entitlements, projects=["ENG"])

        assert result.truncated_by_tier_limit is True
        assert result.issues_fetched == 1
        assert result.watermark_utc == prior_wm
        assert dest.get_watermark(source_key) == prior_wm


def test_license_info_reads_jira_site_url_envvar(tmp_path, monkeypatch):
    from jirapipe.license import verify_license_key

    priv = tmp_path / "test_ed25519.pem"
    pub = init_keys(priv)
    monkeypatch.setattr(
        "jirapipe.cli.verify_license_key",
        lambda k, site_url=None: verify_license_key(k, public_key_b64=pub, site_url=site_url),
    )

    key = sign_license(priv, tier="team", org="Acme", days=30, site="allowed.atlassian.net")
    runner = CliRunner()

    res_ok = runner.invoke(
        main,
        ["license-info", "--license-key", key],
        env={"JIRA_SITE_URL": "https://allowed.atlassian.net"},
    )
    assert res_ok.exit_code == 0, res_ok.output
    assert json.loads(res_ok.output)["site"] == "allowed.atlassian.net"

    res_bad = runner.invoke(
        main,
        ["license-info", "--license-key", key],
        env={"JIRA_SITE_URL": "https://other.atlassian.net"},
    )
    assert res_bad.exit_code == 1
    assert "scoped to site" in res_bad.output


def test_jql_since_days_and_jsm_project_prefilter(tmp_path):
    from jirapipe.pipeline import build_incremental_jql

    jql = build_incremental_jql(["ENG"], None, "UTC", jql_filter="priority = High", since_days=14)
    assert "project in (ENG)" in jql
    assert "(priority = High)" in jql
    assert "updated >= -14d" in jql

    with respx.mock(base_url="https://demo.atlassian.net", assert_all_called=False) as mock:
        mock.get("/rest/api/3/myself").mock(return_value=httpx.Response(200, json={"timeZone": "UTC"}))
        mock.get("/rest/api/3/field").mock(return_value=httpx.Response(200, json=[]))
        mock.get("/rest/servicedeskapi/servicedesk").mock(
            return_value=httpx.Response(200, json={"values": [{"projectKey": "SUP"}], "isLastPage": True})
        )
        eng_sla = mock.get("/rest/servicedeskapi/request/ENG-1/sla").mock(return_value=httpx.Response(404))
        mock.post("/rest/api/3/search/jql").mock(
            return_value=httpx.Response(
                200,
                json={
                    "issues": [
                        {
                            "id": "1",
                            "key": "ENG-1",
                            "changelog": {"total": 0, "histories": []},
                            "fields": {
                                "created": "2026-12-01T00:00:00Z",
                                "updated": "2026-12-02T00:00:00Z",
                                "project": {"key": "ENG", "name": "Eng"},
                                "issuetype": {"id": "1", "name": "Task", "subtask": False},
                                "status": {"id": "1", "name": "To Do"},
                                "summary": "Skip SLA lookup on Software project",
                                "worklog": {"total": 0, "worklogs": []},
                            },
                        }
                    ],
                    "isLast": True,
                },
            )
        )
        dest = ParquetDestination(tmp_path)
        ent = LicenseEntitlements(
            tier="free",
            org="Free",
            max_issues=1500,
            audit=True,
            changelog_history=True,
            customfield_ddl=True,
            jsm_slas=True,
        )
        with JiraClient("https://demo.atlassian.net", "bot@example.com", "tok") as client:
            res = run_sync(client, dest, ent, projects=["ENG"], include_jsm_slas=True, since_days=14)
        assert res.issues_fetched == 1
        assert eng_sla.call_count == 0


def test_starter_tier_blocks_team_warehouses_via_cli(tmp_path, monkeypatch):
    from jirapipe.license import verify_license_key

    priv = tmp_path / "test_ed25519.pem"
    pub = init_keys(priv)
    monkeypatch.setattr(
        "jirapipe.cli.verify_license_key",
        lambda k, site_url=None: verify_license_key(k, public_key_b64=pub, site_url=site_url),
    )
    key = sign_license(priv, tier="starter", org="Acme", days=30)
    runner = CliRunner()
    res = runner.invoke(
        main,
        [
            "sync",
            "--site-url",
            "https://demo.atlassian.net",
            "--email",
            "bot@example.com",
            "--api-token",
            "tok",
            "--dest",
            "bigquery",
            "--license-key",
            key,
        ],
    )
    assert res.exit_code != 0
    assert "requires a Team or Scale license" in res.output
