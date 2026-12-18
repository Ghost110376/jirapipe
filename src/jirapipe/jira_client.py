"""Jira Cloud REST API v3 client with bounded JQL pagination, 429 backoff, and sub-pagination."""

from __future__ import annotations

import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Iterator
from urllib.parse import urlparse

import httpx


class JiraApiError(RuntimeError):
    """Raised when Jira Cloud returns a non-retryable HTTP error."""


class JiraClient:
    """Jira Cloud REST API v3 client supporting Basic Auth, Bearer tokens, and Scoped Cloud IDs."""

    def __init__(
        self,
        site_url: str,
        email: str,
        api_token: str,
        timeout: float = 30.0,
        max_retries: int = 5,
        sleep_fn: Callable[[float], None] = time.sleep,
        transport: httpx.BaseTransport | None = None,
        cloud_id: str | None = None,
        scoped_token: bool = False,
        auth_mode: str = "basic",
    ) -> None:
        self.site_url = site_url.rstrip("/")
        self.max_retries = max_retries
        self._sleep = sleep_fn
        self._hosts_lock = threading.Lock()
        self.contacted_hosts: set[str] = set()

        resolved_cloud_id = (cloud_id or "").strip() or None
        if scoped_token and not resolved_cloud_id:
            resolved_cloud_id = self._discover_cloud_id(
                self.site_url, timeout=timeout, transport=transport
            )

        self.cloud_id = resolved_cloud_id
        self.api_base_url = (
            f"https://api.atlassian.com/ex/jira/{resolved_cloud_id}"
            if resolved_cloud_id
            else self.site_url
        )

        mode = (auth_mode or "basic").strip().lower()
        if mode not in {"basic", "bearer"}:
            raise ValueError(f"Unsupported auth_mode '{auth_mode}'. Expected 'basic' or 'bearer'.")

        headers: dict[str, str] = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "User-Agent": "OakLabs-JiraPipe/1.1",
        }
        client_auth: tuple[str, str] | None = (email, api_token)
        if mode == "bearer":
            client_auth = None
            headers["Authorization"] = f"Bearer {api_token}"

        self._client = httpx.Client(
            base_url=self.api_base_url,
            auth=client_auth,
            timeout=timeout,
            headers=headers,
            transport=transport,
        )

    def _record_host(self, url_str: str | None) -> None:
        if not url_str:
            return
        host = (urlparse(str(url_str)).hostname or "").lower()
        if host:
            with self._hosts_lock:
                self.contacted_hosts.add(host)

    def _discover_cloud_id(
        self,
        site_url: str,
        timeout: float,
        transport: httpx.BaseTransport | None,
    ) -> str:
        with httpx.Client(base_url=site_url, timeout=timeout, transport=transport) as probe:
            resp = probe.get("/_edge/tenant_info")
            self._record_host(str(resp.url))
        if resp.status_code >= 400:
            raise JiraApiError(
                f"Unable to discover cloudId from {site_url}/_edge/tenant_info "
                f"({resp.status_code}): {resp.text[:200]}"
            )
        cid = str((resp.json() or {}).get("cloudId") or "").strip()
        if not cid:
            raise JiraApiError(f"Missing cloudId in {site_url}/_edge/tenant_info response.")
        return cid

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
                self._record_host(str(resp.url))
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                self._record_host(self.api_base_url)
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

    def get_jsm_project_keys(self) -> set[str] | None:
        """Fetch Jira Service Management project keys upfront to skip Software projects during SLA lookup."""
        keys: set[str] = set()
        start = 0
        limit = 50
        while True:
            resp = self._request(
                "GET",
                "/rest/servicedeskapi/servicedesk",
                params={"start": start, "limit": limit},
            )
            if resp.status_code in (400, 401, 403, 404):
                return None
            if resp.status_code >= 400:
                return None
            data = resp.json()
            values = list(data.get("values") or [])
            for sd in values:
                pkey = str(sd.get("projectKey") or "").strip().upper()
                if pkey:
                    keys.add(pkey)
            if data.get("isLastPage", True) or not values:
                break
            start += len(values)
        return keys

    def get_jsm_slas_batch(
        self,
        issue_keys: list[str],
        max_workers: int = 4,
    ) -> dict[str, list[dict[str, Any]]]:
        """Fetch JSM SLA metrics concurrently for a list of JSM issue keys."""
        if not issue_keys:
            return {}
        if len(issue_keys) == 1 or max_workers <= 1:
            return {k: self.get_jsm_slas(k) for k in issue_keys}
        out: dict[str, list[dict[str, Any]]] = {}
        with ThreadPoolExecutor(max_workers=min(max_workers, len(issue_keys))) as pool:
            futures = {pool.submit(self.get_jsm_slas, k): k for k in issue_keys}
            for fut, key in futures.items():
                out[key] = fut.result()
        return out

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
