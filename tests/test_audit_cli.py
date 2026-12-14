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
        assert data["recommended_jirapipe_tier"] == "starter"
        assert data["recommended_jirapipe_monthly_usd"] == 49
