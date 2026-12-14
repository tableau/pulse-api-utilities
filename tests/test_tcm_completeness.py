from __future__ import annotations

import csv
from dataclasses import dataclass, field
import json
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from conftest import OfflineSafety

pytestmark = pytest.mark.backend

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


def response(body: Any, status: int = 200, *, raw: bool = False) -> requests.Response:
    result = requests.Response()
    result.status_code = status
    result.encoding = "utf-8"
    result._content = (body if raw else json.dumps(body)).encode()
    return result


@dataclass
class ActivityUpstream:
    pages: list[requests.Response | Exception] = field(default_factory=list)
    queries: list[dict[str, list[str]]] = field(default_factory=list)
    requested_paths: list[str] = field(default_factory=list)
    downloads: list[str] = field(default_factory=list)
    empty_logs: bool = False


@pytest.fixture
def activity_upstream(offline: OfflineSafety) -> ActivityUpstream:
    upstream = ActivityUpstream()

    def dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        url = urlsplit(cast(str, request.url))
        if url.netloc == "tcm.invalid" and url.path == "/api/v1/pat/login":
            return response({"sessionToken": "synthetic-session", "tenantId": "tenant"})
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
                return response({"files": [
                    {"path": path, "url": f"https://download.invalid/{index}"}
                    for index, path in enumerate(paths)
                ]})
        if url.netloc == "download.invalid" and request.method == "GET":
            upstream.downloads.append(url.path)
            event = {"eventType": EVENT_TYPE, "eventTime": "2026-01-01T01:00:00Z",
                     "actorUserLuid": "actor", "scopedMetricId": "metric",
                     "subscriptionOperation": "subscribe"}
            return response("" if upstream.empty_logs else json.dumps(event), raw=True)
        if url.netloc == "tableau.invalid":
            if url.path == "/api/3.19/auth/signin" and request.method == "POST":
                return response(
                    '<tsResponse xmlns="http://tableau.com/api"><credentials token="auth">'
                    '<site id="site"/><user id="actor"/></credentials></tsResponse>', raw=True,
                )
            if url.path == "/api/3.19/sites/site/users" and request.method == "GET":
                return response('<tsResponse xmlns="http://tableau.com/api">'
                                '<pagination totalAvailable="0"/><users/></tsResponse>', raw=True)
            if url.path == "/api/-/pulse/definitions" and request.method == "GET":
                return response({"definitions": []})
            if url.path == "/api/-/pulse/metrics/metric" and request.method == "GET":
                return response({"metric": {"name": "Synthetic metric"}})
        return None

    offline.dispatch = dispatch
    return upstream


def analyze(offline: OfflineSafety, **overrides: Any) -> dict[str, Any]:
    result = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, **overrides},
    )
    assert result.status_code == 200
    data = result.get_json()
    assert data["success"] is True
    return data


@pytest.fixture
def unsafe_effects(offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    effects: list[str] = []

    def extraction(*args: Any) -> dict[str, Any]:
        effects.append("extraction")
        return {"success": True, "row_count": len(args[0])}

    def publication(*args: Any) -> dict[str, Any]:
        effects.append("publication")
        return {"success": True, "datasource_id": "synthetic-datasource"}

    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    return effects


@pytest.mark.parametrize("failure", [
    response("denied", 403), requests.exceptions.Timeout("synthetic timeout"),
    response("not-json", raw=True), response("", raw=True), response({}),
    response([]), response({"filePaths": None}), response({"filePaths": "invalid"}),
], ids=["later-403", "timeout", "invalid-json", "empty-body", "missing-paths",
        "non-object", "null-paths", "non-list-paths"])
def test_later_page_failure_retains_rows_and_blocks_unsafe_effects(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    monkeypatch: pytest.MonkeyPatch, failure: requests.Response | Exception,
    unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [response({"filePaths": [PATH], "pageToken": "next"}), failure]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert unsafe_effects == []
    assert activity_upstream.requested_paths == [PATH]
    assert len(data["events_data"]) == 1
    assert data["retrieval_complete"] is False
    assert data["retrieval_status"] == "incomplete"
    assert data["publication_status"] == "blocked"
    assert data["hyper_file"] is None
    assert data["published_datasources"] == []
    assert "incomplete" in data["summary"].lower()
    state = data["retrieval_ranges"][0]
    assert state["event_type"] == EVENT_TYPE
    assert state["start"] == "2026-01-01T00:00:00"
    assert state["end"] == "2026-01-01T23:59:59"
    assert state["complete"] is False
    assert state["warnings"] and all(isinstance(w, str) for w in state["warnings"])
    assert any(not item["success"] and "incomplete" in item["message"].lower()
               for item in data["results"])
    with (offline.output / data["csv_file"]).open(newline="") as export:
        assert len(list(csv.reader(export, delimiter="\t"))) == 2
    assert '"scopedMetricId": "metric"' in (offline.output / data["output_file"]).read_text()


@pytest.mark.parametrize("body", [
    {}, {"files": None}, {"paths": {}}, {"filePaths": [42]},
    {"filePaths": [""]}, {"filePaths": [{"unexpected": PATH}]},
    {"filePaths": [], "pageToken": 7},
], ids=["missing", "null", "object", "numeric-entry", "empty-entry", "missing-path", "bad-token"])
def test_invalid_first_page_is_not_successful_no_data(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, body: Any,
) -> None:
    activity_upstream.pages = [response(body), response({"filePaths": []})]
    data = analyze(offline, publish_datasources=True)
    assert data["retrieval_complete"] is False
    assert data["retrieval_status"] == "incomplete"
    assert data["publication_status"] == "blocked"
    assert "no " not in data["summary"].lower()
    assert data["retrieval_ranges"][0]["warnings"]
    assert activity_upstream.downloads == []


@pytest.mark.parametrize("key", ["filePaths", "files", "paths"])
def test_explicit_empty_collection_is_complete_but_cannot_replace(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    monkeypatch: pytest.MonkeyPatch, key: str, unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [response({key: []})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert unsafe_effects == []
    assert data["retrieval_complete"] is True
    assert data["retrieval_status"] == "complete"
    assert data["publication_status"] == "blocked"
    assert data["retrieval_ranges"][0]["warnings"] == []
    assert "no " in data["summary"].lower()
    assert activity_upstream.requested_paths == activity_upstream.downloads == []


def test_pages_and_date_chunks_deduplicate_normalized_paths_and_encode_tokens(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
) -> None:
    activity_upstream.pages = [
        response({"filePaths": [{"path": PATH}], "pageToken": TOKEN}),
        response({"files": [PATH, {"filePath": OTHER_PATH}]}),
        response({"paths": [{"file": PATH}]}),
    ]
    data = analyze(offline, end_date="2026-01-08")
    assert activity_upstream.requested_paths == [PATH, OTHER_PATH]
    assert len(activity_upstream.downloads) == len(data["events_data"]) == 2
    assert activity_upstream.queries == [
        {"startTime": ["2026-01-01T00:00:00"], "endTime": ["2026-01-07T23:59:59"],
         "eventType": [EVENT_TYPE]},
        {"startTime": ["2026-01-01T00:00:00"], "endTime": ["2026-01-07T23:59:59"],
         "eventType": [EVENT_TYPE], "pageToken": [TOKEN]},
        {"startTime": ["2026-01-08T00:00:00"], "endTime": ["2026-01-08T23:59:59"],
         "eventType": [EVENT_TYPE]},
    ]
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "not_requested"
    assert len(data["retrieval_ranges"]) == 2
    assert all(state["complete"] and not state["warnings"] for state in data["retrieval_ranges"])


def test_one_failed_range_does_not_discard_later_successful_range(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [response("unavailable", 503), response({"filePaths": [PATH]})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, end_date="2026-01-08", publish_datasources=True)
    assert unsafe_effects == []
    assert len(data["events_data"]) == 1
    assert data["retrieval_complete"] is False
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, True]
    assert data["publication_status"] == "blocked"


def test_page_limit_is_explicitly_incomplete_and_preserves_paths(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
) -> None:
    activity_upstream.pages = [response({"filePaths": [PATH], "pageToken": "next"})]
    result = offline.app.tcm_get_activity_log_paths(
        "https://tcm.invalid", "session", "tenant", "log-site",
        "2026-01-01T00:00:00", "2026-01-01T23:59:59", event_type=EVENT_TYPE, max_pages=1,
    )
    assert result["file_paths"] == [PATH]
    assert result["complete"] is False
    assert result["hit_limit"] is True
    assert any("limit" in warning.lower() for warning in result["warnings"])
    assert len(activity_upstream.queries) == 1


def test_zero_rows_after_download_cannot_start_extraction(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    activity_upstream.empty_logs = True
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert unsafe_effects == []
    assert data["events_data"] == []
    assert data["publication_status"] == "blocked"
    assert data["hyper_file"] is None


@pytest.mark.parametrize("publish, expected", [(False, "not_requested"), (True, "succeeded")])
def test_complete_nonempty_outcome(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    publish: bool, expected: str,
) -> None:
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    extracted: list[Any] = []
    published: list[Any] = []

    def extraction(*args: Any) -> dict[str, Any]:
        extracted.append(args)
        return {"success": True, "row_count": len(args[0])}

    def publication(*args: Any) -> dict[str, Any]:
        published.append(args)
        return {"success": True, "datasource_id": "synthetic-datasource"}

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    data = analyze(offline, publish_datasources=publish)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == expected
    assert len(extracted) == 1
    assert len(published) == int(publish)
