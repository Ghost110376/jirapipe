import json

import httpx
import respx
from click.testing import CliRunner

from jirapipe.cli import main


def test_audit_cli_estimates_mar_and_costs():
    with respx.mock(base_url="https://demo.atlassian.net") as mock:
        mock.get("/rest/api/3/field").mock(
            return_value=httpx.Response(200, json=[{"id": "customfield_10020", "name": "Sprint"}])
        )
        mock.get("/rest/api/3/users/search").mock(
            return_value=httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 15)
        )
        mock.post("/rest/api/3/search/jql").mock(
            return_value=httpx.Response(
                200,
                json={
                    "issues": [
                        {
                            "id": "1",
                            "key": "SCRUM-1",
                            "changelog": {
                                "total": 1,
                                "histories": [{"id": "10", "items": [{"field": "status"}, {"field": "assignee"}]}],
                            },
                            "fields": {"worklog": {"total": 1, "worklogs": [{"id": "w1"}]}},
                        }
                    ],
                    "isLast": True,
                },
            )
        )

        runner = CliRunner()
        res = runner.invoke(
            main,
            [
                "audit",
                "--site-url",
                "https://demo.atlassian.net",
                "--email",
                "bot@example.com",
                "--api-token",
                "secret",
                "--projects",
                "SCRUM",
                "--json-output",
            ],
        )
        assert res.exit_code == 0, res.output
        data = json.loads(res.output)
        assert data["active_issues_30d"] == 1
        assert data["changelog_field_items_30d"] == 2
        assert data["worklogs_30d"] == 1
        assert data["estimated_monthly_mar"] == 4
        assert data["estimated_fivetran_monthly_usd"] == 0.0
        assert data["estimated_alphaserve_yearly_usd"] == 1440
        assert data["recommended_jirapipe_tier"] == "starter"
        assert data["recommended_jirapipe_monthly_usd"] == 49


def test_audit_cli_small_instance_shows_zero_free_tiers():
    with respx.mock(base_url="https://small.atlassian.net") as mock:
        mock.get("/rest/api/3/field").mock(return_value=httpx.Response(200, json=[]))
        mock.get("/rest/api/3/users/search").mock(
            return_value=httpx.Response(
                200,
                json=[{"accountType": "atlassian", "active": True}] * 8
                + [{"accountType": "app", "active": True}] * 5,
            )
        )
        mock.post("/rest/api/3/search/jql").mock(
            return_value=httpx.Response(
                200,
                json={
                    "issues": [
                        {
                            "id": "1",
                            "key": "ENG-1",
                            "changelog": {"total": 0, "histories": []},
                            "fields": {"worklog": {"total": 0, "worklogs": []}},
                        }
                    ],
                    "isLast": True,
                },
            )
        )

        runner = CliRunner()
        res = runner.invoke(
            main,
            [
                "audit",
                "--site-url",
                "https://small.atlassian.net",
                "--email",
                "bot@example.com",
                "--api-token",
                "secret",
            ],
        )
        assert res.exit_code == 0, res.output
        assert "Active Jira Users (est.): 8" in res.output
        assert "$0/mo (Fivetran Free Plan up to 500K MAR)" in res.output
        assert "$0/yr (free on Atlassian Marketplace for 1-10 Jira users)" in res.output


def test_audit_cli_large_paginated_users_and_over_500k_mar():
    big_items = [{"field": "status"}] * 500_100
    with respx.mock(base_url="https://large.atlassian.net") as mock:
        mock.get("/rest/api/3/field").mock(return_value=httpx.Response(200, json=[]))
        mock.get("/rest/api/3/users/search").mock(
            side_effect=[
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 100),
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 100),
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 60),
            ]
        )
        mock.post("/rest/api/3/search/jql").mock(
            return_value=httpx.Response(
                200,
                json={
                    "issues": [
                        {
                            "id": "1",
                            "key": "ENG-1",
                            "changelog": {
                                "total": 1,
                                "histories": [{"id": "10", "items": big_items}],
                            },
                            "fields": {"worklog": {"total": 0, "worklogs": []}},
                        }
                    ],
                    "isLast": True,
                },
            )
        )

        runner = CliRunner()
        res_json = runner.invoke(
            main,
            [
                "audit",
                "--site-url",
                "https://large.atlassian.net",
                "--email",
                "bot@example.com",
                "--api-token",
                "secret",
                "--json-output",
            ],
        )
        assert res_json.exit_code == 0, res_json.output
        data = json.loads(res_json.output)
        assert data["active_users_estimate"] == 260
        assert data["estimated_alphaserve_yearly_usd"] == 7800
        assert data["estimated_monthly_mar"] == 500_101
        assert data["estimated_fivetran_monthly_usd"] > 250.0

        # Re-run text output by resetting mocks
    with respx.mock(base_url="https://large.atlassian.net") as mock:
        mock.get("/rest/api/3/field").mock(return_value=httpx.Response(200, json=[]))
        mock.get("/rest/api/3/users/search").mock(
            side_effect=[
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 100),
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 100),
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 60),
            ]
        )
        mock.post("/rest/api/3/search/jql").mock(
            return_value=httpx.Response(
                200,
                json={
                    "issues": [
                        {
                            "id": "1",
                            "key": "ENG-1",
                            "changelog": {
                                "total": 1,
                                "histories": [{"id": "10", "items": big_items}],
                            },
                            "fields": {"worklog": {"total": 0, "worklogs": []}},
                        }
                    ],
                    "isLast": True,
                },
            )
        )
        res_text = runner.invoke(
            main,
            [
                "audit",
                "--site-url",
                "https://large.atlassian.net",
                "--email",
                "bot@example.com",
                "--api-token",
                "secret",
            ],
        )
        assert res_text.exit_code == 0, res_text.output
        assert "(est., scales per changelog update above 500K MAR)" in res_text.output
        assert "$7,800/yr" in res_text.output
