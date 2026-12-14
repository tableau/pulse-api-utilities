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


@pytest.fixture
def activity_upstream(offline: OfflineSafety) -> ActivityUpstream:
    """Dispatch controlled acquisition and download responses at the HTTP boundary."""
    upstream = ActivityUpstream()

    def dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        """Leave unexpected requests to the offline safety guard."""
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
                if isinstance(upstream.url_response, Exception):
                    raise upstream.url_response
                if upstream.url_response is not None:
                    return upstream.url_response
                return response({"files": [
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
    """Exercise the real Flask route and require a retained analysis result."""
    result = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, **overrides},
    )
    assert result.status_code == 200
    data = result.get_json()
    assert data["success"] is True
    return data


@pytest.fixture
def unsafe_effects(offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Capture forbidden extraction/publication attempts without native execution."""
    effects: list[str] = []

    def extraction(*args: Any) -> dict[str, Any]:
        """Record an extraction attempt."""
        effects.append("extraction")
        return {"success": True, "row_count": len(args[0])}

    def publication(*args: Any) -> dict[str, Any]:
        """Record a publication attempt."""
        effects.append("publication")
        return {"success": True, "datasource_id": "synthetic-datasource"}

    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    return effects


def assert_incomplete_analysis(data: dict[str, Any], rows: int, effects: list[str]) -> None:
    """Require recovered analysis, warnings, and blocked replacement together."""
    assert data["retrieval_complete"] is False
    assert data["retrieval_status"] == "incomplete"
    assert data["publication_status"] == "blocked"
    assert data["hyper_file"] is None
    assert data["published_datasources"] == effects == []
    assert len(data["events_data"]) == data["events_analyzed"] == rows
    assert "incomplete" in data["summary"].lower()
    assert "no " not in data["summary"].lower()
    assert any(not item["success"] and "incomplete" in item["message"].lower()
               for item in data["results"])
    assert any(state["warnings"] for state in data["retrieval_ranges"])


def subscription_record(**fields: Any) -> dict[str, Any]:
    """Build a valid subscription with explicit overrides for parsing cases."""
    return {"eventType": EVENT_TYPE, "eventTime": "2026-01-01T01:00:00Z",
            "actorUserLuid": "actor", "scopedMetricId": "metric",
            "subscriptionOperation": "subscribe", **fields}


def exported_rows(offline: OfflineSafety, data: dict[str, Any]) -> list[list[str]]:
    """Read the actual tab-delimited export without duplicating application mapping."""
    with (offline.output / data["csv_file"]).open(newline="") as export:
        return list(csv.reader(export, delimiter="\t"))


@pytest.mark.parametrize("invalid, field_name", [
    ('{"private-marker":', "JSON"), ("null", "object"), ("[]", "object"),
    ("42", "object"), ('"private-marker"', "object"),
    (json.dumps(subscription_record(eventType=None)), "eventType"),
    (json.dumps({"actorUserLuid": "private-marker"}), "eventType"),
    (json.dumps(subscription_record(eventType="access_pulse_homepage")), "eventType"),
], ids=["invalid-json", "null", "list", "number", "string", "null-type",
        "missing-type", "conflicting-type"])
def test_malformed_records_retain_siblings_and_taint_only_file_owners(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], invalid: str, field_name: str,
) -> None:
    """Shared-file parsing failures retain valid exports and block every unsafe effect."""
    activity_upstream.pages = [response({"filePaths": [PATH]}),
                               response({"filePaths": [PATH]}),
                               response({"filePaths": [OTHER_PATH]})]
    activity_upstream.download_responses["/0"] = response(
        "\n" + invalid + "\n" + json.dumps(subscription_record()) + "\n", raw=True,
    )
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, end_date="2026-01-15", publish_datasources=True)
    assert_incomplete_analysis(data, 2, unsafe_effects)
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, False, True]
    for state in data["retrieval_ranges"][:2]:
        warnings = " ".join(state["warnings"])
        assert PATH in warnings and "line 2" in warnings and field_name in warnings
        assert "private-marker" not in warnings
    assert data["retrieval_ranges"][2]["warnings"] == []
    assert exported_rows(offline, data)[1:] == [
        ["2026-01-01T01:00:00Z", EVENT_TYPE, "subscribe", "actor", "", "metric",
         "Synthetic metric", "actor", ""],
    ] * 2


@pytest.mark.parametrize("field_name", [
    "eventType", "eventId", "eventTime", "timestamp", "createdAt", "time",
    "actorUserLuid", "scopedMetricId", "subscriptionOperation", "subscriberUserLuid",
    "targetUserLuid", "metricName", "definitionName", "definitionId", "action",
    "dataSourceId", "subpage", "embeddingWebComponent",
])
@pytest.mark.parametrize("invalid", [{}, ["private-marker"]], ids=["object", "list"])
def test_structured_scalar_fields_are_rejected_before_fallback(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], field_name: str, invalid: Any,
) -> None:
    """Even empty structures and unused fallback aliases invalidate a source record."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    event = subscription_record(timestamp="fallback-time", targetUserLuid="target")
    event[field_name] = invalid
    activity_upstream.download_responses["/0"] = response(json.dumps(event), raw=True)
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert_incomplete_analysis(data, 0, unsafe_effects)
    warnings = " ".join(data["retrieval_ranges"][0]["warnings"])
    assert PATH in warnings and "line 1" in warnings and field_name in warnings
    assert "private-marker" not in warnings
    assert len(exported_rows(offline, data)) == 1


@pytest.mark.parametrize("fields, expected", [
    ({"eventType": EVENT_TYPE}, ["", EVENT_TYPE, "", "", "", "", "", "", ""]),
    ({"eventType": EVENT_TYPE, "eventTime": None, "actorUserLuid": None,
      "scopedMetricId": None, "subscriptionOperation": None, "eventId": None,
      "subscriberUserLuid": None}, ["", EVENT_TYPE, "", "", "", "", "", "", ""]),
    ({"eventType": EVENT_TYPE, "actorUserLuid": "actor", "initiatingUserLuid": "not-actor",
      "targetUserLuid": "target", "timestamp": "alias-time"},
     ["alias-time", EVENT_TYPE, "", "target", "", "", "", "actor", ""]),
    ({"eventType": EVENT_TYPE, "actorUserLuid": "actor", "createdAt": "created-time"},
     ["created-time", EVENT_TYPE, "", "actor", "", "", "", "actor", ""]),
    ({"eventType": EVENT_TYPE, "time": "last-time", "actorUserLuid": "actor",
      "subscriberUserLuid": "subscriber", "targetUserLuid": "target"},
     ["last-time", EVENT_TYPE, "", "subscriber", "", "", "", "actor", ""]),
    ({"eventType": EVENT_TYPE, "eventTime": 0, "actorUserLuid": False,
      "subscriberUserLuid": 123, "subscriptionOperation": True, "eventId": False},
     ["0", EVENT_TYPE, "true", "123", "", "", "", "false", ""]),
])
def test_sparse_and_scalar_records_preserve_explicit_nine_column_values(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    fields: dict[str, Any], expected: list[str],
) -> None:
    """Missing associations are valid; blank lines and scalar normalization lose no rows."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    activity_upstream.download_responses["/0"] = response(
        "\n \t\n" + json.dumps(fields) + "\n\n", raw=True,
    )
    data = analyze(offline)
    assert data["retrieval_complete"] is True
    assert data["retrieval_ranges"][0]["warnings"] == []
    assert len(data["events_data"]) == 1
    assert data["events_data"][0] == dict(zip([
        "event_time", "event_type", "subscription_operation", "subscriber_user_id",
        "subscriber_user_name", "metric_id", "metric_name", "initiating_user_id",
        "initiating_user_name",
    ], expected))
    assert exported_rows(offline, data)[1:] == [expected]


@pytest.mark.parametrize("entries", [
    [{"path": OTHER_PATH, "url": "https://download.invalid/other"}],
    [{"path": OTHER_PATH, "url": "https://download.invalid/other"}, {"path": PATH}],
    [{"path": OTHER_PATH, "url": "https://download.invalid/other"}, 42],
    [{"path": OTHER_PATH, "url": "https://download.invalid/other"},
     {"path": "/unexpected", "url": "https://download.invalid/extra"}],
    [{"path": OTHER_PATH, "url": "https://download.invalid/other"},
     {"path": PATH, "url": 42}],
], ids=["missing", "missing-url", "non-object", "extra", "invalid-url"])
def test_partial_url_entries_recover_valid_siblings(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], entries: list[Any],
) -> None:
    """Incomplete URL collections cannot discard usable entries or permit replacement."""
    activity_upstream.pages = [response({"filePaths": [PATH, OTHER_PATH]})]
    activity_upstream.url_response = response({"files": entries})
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert_incomplete_analysis(data, 1, unsafe_effects)
    assert activity_upstream.downloads == ["/other"]
    assert data["log_count"] == 1
    assert OTHER_PATH in (offline.output / data["output_file"]).read_text()


@pytest.mark.parametrize("failure", [
    response("denied", 403), requests.exceptions.Timeout("synthetic URL timeout"),
    response("not-json", raw=True), response([]), response({}),
    response({"files": None}), response({"files": {}}), response({"files": []}),
], ids=["http", "timeout", "invalid-json", "non-object", "missing-files",
        "null-files", "non-list-files", "empty-files"])
def test_url_acquisition_failure_retains_zero_row_incomplete_analysis(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], failure: requests.Response | Exception,
) -> None:
    """Acquisition failure is not successful no-data or an error-only response."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    activity_upstream.url_response = failure
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert_incomplete_analysis(data, 0, unsafe_effects)
    assert activity_upstream.downloads == []
    assert data["retrieval_ranges"][0]["complete"] is False
    assert data["log_count"] == 0


@pytest.mark.parametrize("failure", [
    response("unavailable", 503), requests.exceptions.Timeout("synthetic download timeout"),
], ids=["http", "timeout"])
@pytest.mark.parametrize("recover_sibling", [True, False], ids=["partial", "zero-recovered"])
def test_download_failure_marks_every_owner_and_retains_siblings(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], failure: requests.Response | Exception, recover_sibling: bool,
) -> None:
    """A shared failed file taints both owning chunks, but not an unrelated chunk."""
    activity_upstream.pages = [
        response({"filePaths": [PATH]}), response({"filePaths": [PATH]}),
        response({"filePaths": [OTHER_PATH] if recover_sibling else []}),
    ]
    activity_upstream.download_responses["/0"] = failure
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, end_date="2026-01-15", publish_datasources=True)
    assert_incomplete_analysis(data, int(recover_sibling), unsafe_effects)
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, False, True]
    assert all(state["warnings"] for state in data["retrieval_ranges"][:2])
    assert data["retrieval_ranges"][2]["warnings"] == []
    assert data["failed_count"] == 1
    assert activity_upstream.requested_paths == ([PATH, OTHER_PATH] if recover_sibling else [PATH])


def test_missing_url_marks_all_owners_without_tainting_reordered_sibling(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str],
) -> None:
    """Match responses by path, not position, and retain all owners of missing paths."""
    activity_upstream.pages = [response({"filePaths": [PATH]}),
                               response({"filePaths": [PATH]}),
                               response({"filePaths": [OTHER_PATH]})]
    activity_upstream.url_response = response({"files": [
        {"path": OTHER_PATH, "url": "https://download.invalid/other"},
    ]})
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, end_date="2026-01-15", publish_datasources=True)
    assert_incomplete_analysis(data, 1, unsafe_effects)
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, False, True]
    assert data["retrieval_ranges"][2]["warnings"] == []


@pytest.mark.parametrize("invalid_entry", [42, {"path": "/extra", "url": "https://download.invalid/extra"}])
def test_extra_or_invalid_url_entry_cannot_establish_complete_retrieval(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], invalid_entry: Any,
) -> None:
    """Even full requested coverage cannot hide an invalid or unexpected response entry."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    activity_upstream.url_response = response({"files": [
        {"path": PATH, "url": "https://download.invalid/valid"}, invalid_entry,
    ]})
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert_incomplete_analysis(data, 1, unsafe_effects)
    assert activity_upstream.downloads == ["/valid"]


def test_reordered_url_entries_preserve_path_content_identity(offline: OfflineSafety,
                                                            activity_upstream: ActivityUpstream) -> None:
    """Reordering valid URL entries preserves complete retrieval and raw file attribution."""
    activity_upstream.pages = [response({"filePaths": [PATH, OTHER_PATH]})]
    activity_upstream.url_response = response({"files": [
        {"path": OTHER_PATH, "url": "https://download.invalid/other"},
        {"path": PATH, "url": "https://download.invalid/first"},
    ]})
    activity_upstream.download_responses["/first"] = response("", raw=True)
    data = analyze(offline)
    assert data["retrieval_complete"] is True
    assert len(data["events_data"]) == 1
    raw_logs = (offline.output / data["output_file"]).read_text()
    assert f"LOG FILE: {OTHER_PATH}\n" in raw_logs
    assert f"LOG FILE: {PATH}\n" in raw_logs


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


@pytest.mark.parametrize("unexpected_path", [
    "/synthetic/unexpected-part.json",
    "/synthetic/eventType=access_pulse_homepage/part.json",
], ids=["unclassified", "nonmatching-type"])
@pytest.mark.parametrize("later_page", [False, True], ids=["single-page", "later-page"])
def test_unexpected_path_retains_siblings_and_blocks_replacement(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], unexpected_path: str, later_page: bool,
) -> None:
    """Unexpected paths taint the range even after later valid pages are recovered."""
    first_page: dict[str, Any] = {"filePaths": [PATH, unexpected_path]}
    if later_page:
        first_page["pageToken"] = TOKEN
    activity_upstream.pages = [response(first_page)]
    if later_page:
        activity_upstream.pages.append(response({"filePaths": [OTHER_PATH]}))
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    expected_paths = [PATH, OTHER_PATH] if later_page else [PATH]
    assert activity_upstream.requested_paths == expected_paths
    assert len(activity_upstream.queries) == (2 if later_page else 1)
    assert activity_upstream.pages == []
    assert_incomplete_analysis(data, len(expected_paths), unsafe_effects)
    state = data["retrieval_ranges"][0]
    assert state["complete"] is False
    assert any("path" in warning.lower() and "page 1" in warning.lower()
               for warning in state["warnings"])
    assert all(row["subscription_operation"] == "subscribe" for row in data["events_data"])
    assert len(exported_rows(offline, data)) == len(expected_paths) + 1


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


@pytest.mark.parametrize("lookup", ["users", "definitions", "metric"])
@pytest.mark.parametrize("failure", [
    response("unavailable", 503), requests.exceptions.Timeout("synthetic lookup timeout"),
    response("invalid", raw=True),
], ids=["http", "timeout", "malformed"])
def test_enrichment_failures_warn_without_blocking_complete_publication(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], lookup: str, failure: requests.Response | Exception,
) -> None:
    """Name lookup failures are warnings, not missing source events or publication guards."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    dispatch = offline.dispatch
    assert dispatch is not None
    paths = {"users": "/api/3.19/sites/site/users", "definitions": "/api/-/pulse/definitions",
             "metric": "/api/-/pulse/metrics/metric"}
    calls: list[str] = []

    def failing_lookup(request: requests.PreparedRequest) -> requests.Response | None:
        if urlsplit(cast(str, request.url)).path == paths[lookup]:
            calls.append(lookup)
            if isinstance(failure, Exception):
                raise failure
            return failure
        return dispatch(request)

    offline.dispatch = failing_lookup
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert calls == [lookup]
    assert data["retrieval_complete"] is True
    assert data["retrieval_ranges"][0]["warnings"] == []
    assert data["publication_status"] == "succeeded"
    assert unsafe_effects == ["extraction", "publication"]
    assert len(exported_rows(offline, data)) == 2
    assert any(not item["success"] and lookup in item["message"].lower()
               for item in data["results"])


def test_later_user_page_failure_warns_without_tainting_retrieval(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str],
) -> None:
    """A failed second user page cannot silently masquerade as complete enrichment."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    dispatch = offline.dispatch
    assert dispatch is not None
    pages: list[str] = []

    def user_pages(request: requests.PreparedRequest) -> requests.Response | None:
        url = urlsplit(cast(str, request.url))
        if url.path == "/api/3.19/sites/site/users":
            page = parse_qs(url.query)["pageNumber"][0]
            pages.append(page)
            if page == "1":
                users = ''.join(f'<user id="user-{i}" name="name-{i}"/>' for i in range(1000))
                return response('<tsResponse xmlns="http://tableau.com/api">'
                                '<pagination totalAvailable="1001"/><users>' + users
                                + '</users></tsResponse>', raw=True)
            return response("unavailable", 503)
        return dispatch(request)

    offline.dispatch = user_pages
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert pages == ["1", "2"]
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "succeeded"
    assert unsafe_effects == ["extraction", "publication"]
    assert any(not item["success"] and "users" in item["message"].lower()
               for item in data["results"])


@pytest.mark.parametrize("failure", [response("denied", 401),
                                      requests.exceptions.Timeout("synthetic auth timeout")],
                         ids=["http", "timeout"])
def test_tableau_auth_failure_blocks_publication_but_retains_complete_analysis(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], failure: requests.Response | Exception,
) -> None:
    """Failed enrichment credentials cannot erase complete rows or reach publication."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    dispatch = offline.dispatch
    assert dispatch is not None
    calls: list[str] = []

    def denied_auth(request: requests.PreparedRequest) -> requests.Response | None:
        if urlsplit(cast(str, request.url)).path == "/api/3.19/auth/signin":
            calls.append("auth")
            if isinstance(failure, Exception):
                raise failure
            return failure
        return dispatch(request)

    offline.dispatch = denied_auth
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, publish_datasources=True)
    assert calls == ["auth"]
    assert data["retrieval_complete"] is True
    assert data["retrieval_status"] == "complete"
    assert data["publication_status"] == "blocked"
    assert "credentials unavailable" in data["publication_message"].lower()
    assert "publication" not in unsafe_effects
    assert data["published_datasources"] == []
    assert len(data["events_data"]) == 1
    assert data["events_data"][0]["metric_name"] == ""
    assert len(exported_rows(offline, data)) == 2
    assert '"scopedMetricId": "metric"' in (offline.output / data["output_file"]).read_text()


def test_complete_empty_range_does_not_block_nonempty_sibling_publication(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str],
) -> None:
    """Eligibility applies to complete retrieval and total rows, not rows in every chunk."""
    activity_upstream.pages = [response({"filePaths": []}), response({"filePaths": [PATH]})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = analyze(offline, end_date="2026-01-08", publish_datasources=True)
    assert data["retrieval_complete"] is True
    assert [state["complete"] for state in data["retrieval_ranges"]] == [True, True]
    assert data["publication_status"] == "succeeded"
    assert unsafe_effects == ["extraction", "publication"]
    assert len(exported_rows(offline, data)) == 2


@pytest.mark.parametrize("stage", ["extraction", "publication"])
@pytest.mark.parametrize("failure", [
    {"success": False, "error": "synthetic stage failure"},
    RuntimeError("synthetic stage exception"), requests.exceptions.Timeout("synthetic stage timeout"),
], ids=["returned-failure", "exception", "timeout"])
def test_attempted_stage_failure_retains_complete_rows_and_exports_without_retry(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    stage: str, failure: dict[str, Any] | Exception,
) -> None:
    """An attempted output failure is distinct from incomplete retrieval or a blocked attempt."""
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    calls: list[str] = []

    def extraction(*args: Any) -> dict[str, Any]:
        calls.append("extraction")
        assert len(args[0]) == 1
        if stage == "extraction":
            if isinstance(failure, Exception):
                raise failure
            return failure
        return {"success": True, "row_count": len(args[0])}

    def publication(*args: Any) -> dict[str, Any]:
        calls.append("publication")
        if isinstance(failure, Exception):
            raise failure
        return failure

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    data = analyze(offline, publish_datasources=True)
    assert calls == (["extraction"] if stage == "extraction" else ["extraction", "publication"])
    assert data["retrieval_complete"] is True
    assert data["retrieval_ranges"][0]["warnings"] == []
    assert data["publication_status"] == "failed"
    assert data["published_datasources"] == []
    assert bool(data["hyper_file"]) == (stage == "publication")
    assert len(data["events_data"]) == 1
    assert len(exported_rows(offline, data)) == 2
    assert '"scopedMetricId": "metric"' in (offline.output / data["output_file"]).read_text()
    assert stage in data["publication_message"].lower()
    if stage == "publication" and isinstance(failure, requests.exceptions.Timeout):
        messages = data["publication_message"] + " ".join(item["message"] for item in data["results"])
        assert "unknown" in messages.lower() or "uncertain" in messages.lower()
        assert "unchanged" not in messages.lower()


def test_native_unavailable_is_blocked_with_reason(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [response({"filePaths": [PATH]})]
    data = analyze(offline, publish_datasources=True)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "blocked"
    assert "tableauhyperapi" in data["publication_message"]
    assert unsafe_effects == []
    assert len(exported_rows(offline, data)) == 2


@pytest.mark.parametrize("publish", [True, False])
def test_early_empty_analysis_has_consistent_outcome_keys(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, publish: bool,
) -> None:
    activity_upstream.pages = [response({"filePaths": []})]
    data = analyze(offline, publish_datasources=publish)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == ("blocked" if publish else "not_requested")
    assert data.get("publication_message") == (
        "Publication blocked: retrieval must be complete and contain rows" if publish else None)
    assert data.get("log_count") == data.get("failed_count") == 0
    assert data.get("unique_users") == data.get("unique_metrics") == 0
    assert "csv_file" in data and data["csv_file"] is None
    assert "output_file" in data and data["output_file"] is None
