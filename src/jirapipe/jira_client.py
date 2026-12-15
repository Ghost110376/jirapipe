"""Jira Cloud REST API v3 client with bounded JQL pagination, 429 backoff, and sub-pagination."""

from __future__ import annotations

import random
import time
from typing import Any, Callable, Iterator

import httpx


class JiraApiError(RuntimeError):
    """Raised when Jira Cloud returns a non-retryable HTTP error."""


class JiraClient:
    """Synchronous Jira Cloud REST API v3 client using Basic Auth (email + API token)."""

    def __init__(
        self,
        site_url: str,
        email: str,
        api_token: str,
        timeout: float = 30.0,
        max_retries: int = 5,
        sleep_fn: Callable[[float], None] = time.sleep,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.site_url = site_url.rstrip("/")
        self.max_retries = max_retries
        self._sleep = sleep_fn
        self._client = httpx.Client(
            base_url=self.site_url,
            auth=(email, api_token),
            timeout=timeout,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": "OakLabs-JiraPipe/1.0",
            },
            transport=transport,
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "JiraClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        for attempt in range(self.max_retries + 1):
            try:
                resp = self._client.request(method, path, **kwargs)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt >= self.max_retries:
                    raise JiraApiError(
                        f"Jira API {method} {path} failed after {self.max_retries + 1} attempts "
                        f"({type(exc).__name__}: {exc})"
                    ) from exc
                delay = self._compute_backoff(None, attempt)
                self._sleep(delay)
                continue
            if resp.status_code == 429 or 500 <= resp.status_code < 600:
                if attempt >= self.max_retries:
                    raise JiraApiError(
                        f"Jira API {method} {path} failed after {self.max_retries + 1} attempts "
                        f"(HTTP {resp.status_code}): {resp.text[:300]}"
                    )
                delay = self._compute_backoff(resp, attempt)
                self._sleep(delay)
                continue
            return resp
        raise JiraApiError(f"Jira API {method} {path} exhausted retries.")

    @staticmethod
    def _compute_backoff(resp: httpx.Response | None, attempt: int) -> float:
        if resp is not None:
            retry_after = resp.headers.get("Retry-After")
            if retry_after:
                try:
                    parsed = float(retry_after)
                    if parsed > 0:
                        return parsed
                except ValueError:
                    pass
        base = min(60.0, 2.0**attempt)
        jitter = random.uniform(0.0, 0.5)
        return base + jitter

    def get_myself_timezone(self) -> str:
        resp = self._request("GET", "/rest/api/3/myself")
        if resp.status_code >= 400:
            raise JiraApiError(f"GET /rest/api/3/myself failed ({resp.status_code}): {resp.text[:200]}")
        data = resp.json()
        return str(data.get("timeZone") or "UTC")

    def get_fields(self) -> list[dict[str, Any]]:
        resp = self._request("GET", "/rest/api/3/field")
        if resp.status_code >= 400:
            raise JiraApiError(f"GET /rest/api/3/field failed ({resp.status_code}): {resp.text[:200]}")
        return list(resp.json())

    def iter_issues_jql(
        self,
        jql: str,
        expand_changelog: bool = True,
        page_size: int = 100,
    ) -> Iterator[dict[str, Any]]:
        """Iterate issues from POST /rest/api/3/search/jql using nextPageToken pagination."""
        next_token: str | None = None
        while True:
            payload: dict[str, Any] = {
                "jql": jql,
                "maxResults": max(1, min(100, page_size)),
                "fields": ["*all"],
            }
            if expand_changelog:
                payload["expand"] = "changelog"
            if next_token:
                payload["nextPageToken"] = next_token

            resp = self._request("POST", "/rest/api/3/search/jql", json=payload)
            if resp.status_code >= 400:
                raise JiraApiError(
                    f"POST /rest/api/3/search/jql failed ({resp.status_code}): {resp.text[:300]}"
                )
            data = resp.json()
            issues = data.get("issues") or []
            for issue in issues:
                yield issue

            next_token = data.get("nextPageToken")
            if data.get("isLast", False) or not next_token or not issues:
                break

    def get_full_changelog(
        self,
        issue_key: str,
        inline_changelog: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Return full changelog histories, sub-paginating when inline histories are truncated."""
        if inline_changelog is not None:
            histories = list(inline_changelog.get("histories") or [])
            total = int(inline_changelog.get("total", len(histories)))
            if total <= len(histories):
                return histories

        all_histories: list[dict[str, Any]] = []
        start_at = 0
        max_results = 100
        while True:
            resp = self._request(
                "GET",
                f"/rest/api/3/issue/{issue_key}/changelog",
                params={"startAt": start_at, "maxResults": max_results},
            )
            if resp.status_code >= 400:
                raise JiraApiError(
                    f"GET /rest/api/3/issue/{issue_key}/changelog failed ({resp.status_code}): {resp.text[:200]}"
                )
            data = resp.json()
            values = list(data.get("values") or [])
            all_histories.extend(values)
            total = int(data.get("total", len(all_histories)))
            if data.get("isLast", False) or len(all_histories) >= total or not values:
                break
            start_at += len(values)
        return all_histories

    def get_full_worklogs(
        self,
        issue_key: str,
        inline_worklog: dict[str, Any] | None = None,
    ) -> list[dict[str, Any]]:
        """Return full issue worklogs, paginating if > inline maxResults."""
        if inline_worklog is not None:
            worklogs = list(inline_worklog.get("worklogs") or [])
            total = int(inline_worklog.get("total", len(worklogs)))
            if total <= len(worklogs):
                return worklogs

        all_worklogs: list[dict[str, Any]] = []
        start_at = 0
        max_results = 100
        while True:
            resp = self._request(
                "GET",
                f"/rest/api/3/issue/{issue_key}/worklog",
                params={"startAt": start_at, "maxResults": max_results},
            )
            if resp.status_code >= 400:
                raise JiraApiError(
                    f"GET /rest/api/3/issue/{issue_key}/worklog failed ({resp.status_code}): {resp.text[:200]}"
                )
            data = resp.json()
            values = list(data.get("worklogs") or [])
            all_worklogs.extend(values)
            total = int(data.get("total", len(all_worklogs)))
            if len(all_worklogs) >= total or not values:
                break
            start_at += len(values)
        return all_worklogs

    def get_jsm_slas(self, issue_key: str) -> list[dict[str, Any]]:
        """Fetch JSM SLA metrics for a service request; returns [] cleanly for non-JSM issues."""
        all_slas: list[dict[str, Any]] = []
        start = 0
        limit = 50
        while True:
            resp = self._request(
                "GET",
                f"/rest/servicedeskapi/request/{issue_key}/sla",
                params={"start": start, "limit": limit},
            )
            if resp.status_code in (400, 403, 404):
                return []
            if resp.status_code >= 400:
                raise JiraApiError(
                    f"GET /rest/servicedeskapi/request/{issue_key}/sla failed ({resp.status_code}): {resp.text[:200]}"
                )
            data = resp.json()
            values = list(data.get("values") or [])
            all_slas.extend(values)
            if data.get("isLastPage", True) or not values:
                break
            start += len(values)
        return all_slas

    def get_active_user_count_estimate(self, max_users: int = 2000) -> int:
        """Estimate active licensed Jira user count via paginated /users/search."""
        active_count = 0
        start_at = 0
        page_size = 100
        max_pages = 50

        for _ in range(max_pages):
            resp = self._request(
                "GET",
                "/rest/api/3/users/search",
                params={"startAt": start_at, "maxResults": page_size},
            )
            if resp.status_code in (401, 403) or resp.status_code >= 400:
                return active_count
            users = resp.json()
            if not isinstance(users, list) or not users:
                break
            active_count += sum(
                1 for u in users if u.get("accountType") == "atlassian" and u.get("active", True)
            )
            if active_count >= max_users:
                return max_users
            if len(users) < page_size:
                break
            start_at += len(users)

        return active_count
