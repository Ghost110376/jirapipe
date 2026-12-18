import httpx
import pytest
import respx

from jirapipe.jira_client import JiraApiError, JiraClient


def test_jql_pagination_429_retry_and_sub_pagination():
    sleeps: list[float] = []

    with respx.mock(base_url="https://demo.atlassian.net") as mock:
        jql_route = mock.post("/rest/api/3/search/jql").mock(
            side_effect=[
                httpx.Response(429, headers={"Retry-After": "2"}),
                httpx.Response(
                    200,
                    json={
                        "issues": [
                            {
                                "id": "10",
                                "key": "ENG-10",
                                "changelog": {"total": 2, "histories": [{"id": "1"}]},
                                "fields": {"worklog": {"total": 2, "worklogs": [{"id": "w1"}]}},
                            }
                        ],
                        "nextPageToken": "tok-2",
                        "isLast": False,
                    },
                ),
                httpx.Response(
                    200,
                    json={
                        "issues": [{"id": "11", "key": "ENG-11"}],
                        "isLast": True,
                    },
                ),
            ]
        )

        mock.get("/rest/api/3/issue/ENG-10/changelog").mock(
            side_effect=[
                httpx.Response(200, json={"total": 2, "isLast": False, "values": [{"id": "1"}]}),
                httpx.Response(200, json={"total": 2, "isLast": True, "values": [{"id": "2"}]}),
            ]
        )
        mock.get("/rest/api/3/issue/ENG-10/worklog").mock(
            side_effect=[
                httpx.Response(200, json={"total": 2, "worklogs": [{"id": "w1"}]}),
                httpx.Response(200, json={"total": 2, "worklogs": [{"id": "w2"}]}),
            ]
        )
        mock.get("/rest/servicedeskapi/request/ENG-10/sla").mock(
            return_value=httpx.Response(404, json={"errorMessage": "Not a service request"})
        )

        with JiraClient(
            "https://demo.atlassian.net",
            "bot@example.com",
            "tok",
            sleep_fn=sleeps.append,
        ) as client:
            issues = list(client.iter_issues_jql("project = ENG"))
            assert [i["key"] for i in issues] == ["ENG-10", "ENG-11"]
            assert sleeps == [2.0]
            assert jql_route.call_count == 3

            ch = client.get_full_changelog("ENG-10", issues[0]["changelog"])
            assert [h["id"] for h in ch] == ["1", "2"]

            wls = client.get_full_worklogs("ENG-10", issues[0]["fields"]["worklog"])
            assert [w["id"] for w in wls] == ["w1", "w2"]

            slas = client.get_jsm_slas("ENG-10")
            assert slas == []


def test_transient_timeout_and_transport_retry_and_sla_400():
    sleeps: list[float] = []

    with respx.mock(base_url="https://demo.atlassian.net") as mock:
        mock.get("/rest/api/3/myself").mock(
            side_effect=[
                httpx.ReadTimeout("timed out"),
                httpx.ConnectError("reset"),
                httpx.Response(200, json={"timeZone": "America/New_York"}),
            ]
        )
        mock.get("/rest/servicedeskapi/request/ENG-1/sla").mock(
            return_value=httpx.Response(400, json={"errorMessage": "Not a service request"})
        )
        mock.get("/rest/api/3/users/search").mock(
            side_effect=[
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 100),
                httpx.Response(200, json=[{"accountType": "atlassian", "active": True}] * 35),
            ]
        )

        with JiraClient(
            "https://demo.atlassian.net",
            "bot@example.com",
            "tok",
            max_retries=3,
            sleep_fn=sleeps.append,
        ) as client:
            assert client.get_myself_timezone() == "America/New_York"
            assert len(sleeps) == 2
            assert 1.0 <= sleeps[0] <= 1.5
            assert 2.0 <= sleeps[1] <= 2.5
            assert client.get_jsm_slas("ENG-1") == []
            assert client.get_active_user_count_estimate() == 135

        # Exhausted transport retries raise JiraApiError
        mock.get("/rest/api/3/field").mock(side_effect=httpx.ReadTimeout("always down"))
        with JiraClient(
            "https://demo.atlassian.net",
            "bot@example.com",
            "tok",
            max_retries=1,
            sleep_fn=sleeps.append,
        ) as client:
            with pytest.raises(JiraApiError, match="ReadTimeout"):
                client.get_fields()


def test_scoped_token_cloud_id_bearer_and_jsm_project_filter():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "demo.atlassian.net" and request.url.path == "/_edge/tenant_info":
            return httpx.Response(200, json={"cloudId": "cloud-abc-123"})
        if request.url.host == "api.atlassian.com" and request.url.path == "/ex/jira/cloud-abc-123/rest/api/3/myself":
            assert request.headers["Authorization"] == "Bearer sa-token"
            return httpx.Response(200, json={"timeZone": "UTC"})
        if request.url.host == "api.atlassian.com" and request.url.path == "/ex/jira/cloud-abc-123/rest/servicedeskapi/servicedesk":
            return httpx.Response(200, json={"values": [{"projectKey": "SUP"}], "isLastPage": True})
        if request.url.host == "api.atlassian.com" and request.url.path == "/ex/jira/cloud-abc-123/rest/servicedeskapi/request/SUP-1/sla":
            return httpx.Response(200, json={"values": [{"id": "1", "name": "TTF"}], "isLastPage": True})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    with JiraClient(
        "https://demo.atlassian.net",
        "",
        "sa-token",
        scoped_token=True,
        auth_mode="bearer",
        transport=transport,
    ) as client:
        assert client.cloud_id == "cloud-abc-123"
        assert client.get_myself_timezone() == "UTC"
        assert client.get_jsm_project_keys() == {"SUP"}
        slas = client.get_jsm_slas_batch(["SUP-1"])
        assert slas["SUP-1"][0]["name"] == "TTF"
        assert client.contacted_hosts == {"demo.atlassian.net", "api.atlassian.com"}
