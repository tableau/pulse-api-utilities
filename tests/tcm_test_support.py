from __future__ import annotations

from dataclasses import dataclass, field
import json
from typing import Any, TYPE_CHECKING, cast
from urllib.parse import parse_qs, urlsplit

import requests

if TYPE_CHECKING:
    from conftest import OfflineSafety


EVENT_TYPE = "metric_subscription_change"
PATH = f"/synthetic/eventType={EVENT_TYPE}/part-1.json"
OTHER_PATH = f"/synthetic/eventType={EVENT_TYPE}/part-2.json"
TOKEN = "next+/=&?token"
PAYLOAD = {
    "tcm_uri": "https://tcm.invalid", "pat_token": "synthetic-pat",
    "site_luid": "log-site", "tableau_server": "https://tableau.invalid",
    "tableau_site_id": "synthetic-site", "tableau_pat_name": "synthetic-name",
    "tableau_pat_token": "synthetic-pat", "date_range_type": "custom",
    "start_date": "2026-01-01", "end_date": "2026-01-01",
}


def http_response(body: Any, status: int = 200, *, raw: bool = False) -> requests.Response:
    """Build synthetic HTTP responses consumed by the real requests helpers."""
    result = requests.Response()
    result.status_code = status
    result.encoding = "utf-8"
    result._content = (body if raw else json.dumps(body)).encode()
    return result


@dataclass
class ActivityUpstream:
    """Control upstream HTTP failures without replacing application behavior."""

    pages: list[requests.Response | Exception] = field(default_factory=list)
    queries: list[dict[str, list[str]]] = field(default_factory=list)
    requested_paths: list[str] = field(default_factory=list)
    downloads: list[str] = field(default_factory=list)
    empty_logs: bool = False
    url_response: requests.Response | Exception | None = None
    download_responses: dict[str, requests.Response | Exception] = field(default_factory=dict)


def install_activity_upstream(offline: OfflineSafety) -> ActivityUpstream:
    """Dispatch controlled acquisition and download responses at the HTTP boundary."""
    upstream = ActivityUpstream()

    def dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        """Leave unexpected requests to the offline safety guard."""
        url = urlsplit(cast(str, request.url))
        if url.netloc == "tcm.invalid" and url.path == "/api/v1/pat/login":
            return http_response({"sessionToken": "synthetic-session", "tenantId": "tenant"})
        if (url.netloc == "tcm.invalid"
                and url.path == "/api/v1/tenants/tenant/sites/log-site/activitylog"):
            if request.method == "GET":
                upstream.queries.append(parse_qs(url.query))
                if not upstream.pages:
                    offline.deny("Unexpected activity path page")
                page = upstream.pages.pop(0)
                if isinstance(page, Exception):
                    raise page
                return page
            if request.method == "POST":
                paths = json.loads(cast(str, request.body))["files"]
                upstream.requested_paths.extend(paths)
                if isinstance(upstream.url_response, Exception):
                    raise upstream.url_response
                if upstream.url_response is not None:
                    return upstream.url_response
                return http_response({"files": [
                    {"path": path, "url": f"https://download.invalid/{index}"}
                    for index, path in enumerate(paths)
                ]})
        if url.netloc == "download.invalid" and request.method == "GET":
            upstream.downloads.append(url.path)
            if url.path in upstream.download_responses:
                download = upstream.download_responses[url.path]
                if isinstance(download, Exception):
                    raise download
                return download
            event = {"eventType": EVENT_TYPE, "eventTime": "2026-01-01T01:00:00Z",
                     "actorUserLuid": "actor", "scopedMetricId": "metric",
                     "subscriptionOperation": "subscribe"}
            return http_response("" if upstream.empty_logs else json.dumps(event), raw=True)
        if url.netloc == "tableau.invalid":
            if url.path == "/api/3.19/auth/signin" and request.method == "POST":
                return http_response(
                    '<tsResponse xmlns="http://tableau.com/api"><credentials token="auth">'
                    '<site id="site"/><user id="actor"/></credentials></tsResponse>', raw=True,
                )
            if url.path == "/api/3.19/sites/site/users" and request.method == "GET":
                return http_response('<tsResponse xmlns="http://tableau.com/api">'
                                     '<pagination totalAvailable="0"/><users/></tsResponse>', raw=True)
            if url.path == "/api/-/pulse/definitions" and request.method == "GET":
                return http_response({"definitions": []})
            if url.path == "/api/-/pulse/metrics/metric" and request.method == "GET":
                return http_response({"metric": {"name": "Synthetic metric"}})
        return None

    offline.dispatch = dispatch
    return upstream
