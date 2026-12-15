from __future__ import annotations

import csv
from functools import partial
import json
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from conftest import OfflineSafety
from tcm_test_support import ActivityUpstream, EVENT_TYPE, OTHER_PATH, PATH, PAYLOAD, TOKEN, http_response

pytestmark = pytest.mark.backend

def request_activity_report(offline: OfflineSafety, **overrides: Any) -> dict[str, Any]:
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


@pytest.mark.parametrize("publishing", [True, "on"])
@pytest.mark.parametrize("acknowledgement", [
    {}, {"acknowledge_replacement": False}, {"acknowledge_replacement": None},
    {"acknowledge_replacement": "true"}, {"acknowledge_replacement": 1},
], ids=["missing", "false", "null", "string", "number"])
def test_publishing_requires_literal_true_acknowledgement_before_any_effects(
    offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch,
    acknowledgement: dict[str, Any], publishing: bool | str,
) -> None:
    """Reject unacknowledged replacement before authentication or output creation."""
    calls: list[requests.PreparedRequest] = []
    effects: list[str] = []

    def capture_dispatch(request: requests.PreparedRequest) -> requests.Response:
        """Record unexpected remote requests and stop them at login."""
        calls.append(request)
        # Stop old code at login without triggering the offline denial/teardown guard.
        return http_response({"error": "synthetic remote call must not occur"}, 503)

    def capture_effect(*args: Any, effect_name: str, **kwargs: Any) -> dict[str, Any]:
        """Record an unexpected native or publication effect without executing it."""
        effects.append(effect_name)
        return {"success": False, "error": "synthetic effect must not occur"}

    offline.dispatch = capture_dispatch
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    for name in ("HyperProcess", "create_hyper_extract_from_data", "create_multi_table_hyper_extract",
                 "publish_hyper_file", "publish_datasource_file"):
        monkeypatch.setattr(offline.app, name, partial(capture_effect, effect_name=name))

    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, "publish_datasources": publishing, **acknowledgement},
    )
    data = response.get_json()
    assert response.status_code == 400, (
        f"Expected early acknowledgement validation; got {response.status_code}, "
        f"body={data}, dispatch={[request.url for request in calls]}"
    )
    assert data["success"] is False
    assert "acknowledge_replacement" in data["error"]
    assert "boolean true" in data["error"].lower()
    assert "retrieval_complete" not in data
    assert "retrieval_status" not in data
    assert "retrieval_ranges" not in data
    assert calls == []
    assert effects == []
    assert list(offline.output.iterdir()) == []


@pytest.mark.parametrize("publishing", [{}, {"publish_datasources": False}],
                         ids=["omitted", "false"])
def test_nonpublishing_needs_no_replacement_acknowledgement(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, publishing: dict[str, Any],
) -> None:
    """Allow analysis without replacement acknowledgement when publishing is not requested."""
    activity_upstream.pages = [http_response({"files": []})]
    assert "acknowledge_replacement" not in PAYLOAD
    data = request_activity_report(offline, **publishing)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "not_requested"


@pytest.mark.parametrize("field", ["project_name", "datasource_prefix"])
@pytest.mark.parametrize("value", ["", "   ", None, 1])
@pytest.mark.parametrize("publishing", [True, "on"])
def test_invalid_publication_target_rejected_before_effects(
    offline: OfflineSafety, field: str, value: Any, publishing: bool | str,
) -> None:
    calls: list[requests.PreparedRequest] = []

    def dispatch(request: requests.PreparedRequest) -> requests.Response:
        calls.append(request)
        return http_response({"error": "unexpected login"}, 503)

    offline.dispatch = dispatch
    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={
            **PAYLOAD, "publish_datasources": publishing, "acknowledge_replacement": True,
            field: value,
        },
    )
    assert response.status_code == 400
    assert response.get_json()["success"] is False
    assert field in response.get_json()["error"]
    assert calls == []
    assert list(offline.output.iterdir()) == []


def test_nonpublishing_ignores_empty_publication_target(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
) -> None:
    activity_upstream.pages = [http_response({"files": []})]
    data = request_activity_report(offline, project_name="", datasource_prefix="   ")
    assert data["publication_status"] == "not_requested"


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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": OTHER_PATH, "size": 0}]})]
    activity_upstream.download_responses["/0"] = http_response(
        "\n" + invalid + "\n" + json.dumps(subscription_record()) + "\n", raw=True,
    )
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, end_date="2026-01-15", publish_datasources=True,
                                   acknowledge_replacement=True)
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


@pytest.mark.parametrize("event_type", [EVENT_TYPE, "access_pulse_homepage"],
                         ids=["matching-type", "conflicting-type"])
def test_scalar_diagnostic_order_precedes_event_type_validation(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], event_type: str,
) -> None:
    """Structured fields win over type conflicts, in schema order and at physical lines."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": OTHER_PATH, "size": 0}]})]
    invalid = subscription_record(eventType=event_type)
    # Insert eventId last so diagnostics cannot accidentally follow input key order.
    invalid.update(embeddingWebComponent=["private-marker"], actorUserLuid={},
                   eventId={"private-marker": True})
    sibling = subscription_record(eventTime="2026-01-01T02:00:00Z",
                                  subscriptionOperation="unsubscribe")
    activity_upstream.download_responses["/0"] = http_response(
        "\r\n \t\r\n" + json.dumps(invalid) + "\r\n\t\r\n" + json.dumps(sibling) + "\r\n",
        raw=True,
    )
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, end_date="2026-01-15", publish_datasources=True,
                                   acknowledge_replacement=True)
    assert_incomplete_analysis(data, 2, unsafe_effects)
    warnings = [f"{PATH}, line 3: invalid scalar field {field}"
                for field in ("eventId", "actorUserLuid", "embeddingWebComponent")]
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, False, True]
    assert [state["warnings"] for state in data["retrieval_ranges"]] == [warnings, warnings, []]
    assert [item["message"] for item in data["results"]
            if item["message"].startswith("⚠️ Incomplete retrieval:")] == [
        f"⚠️ Incomplete retrieval: {warning}" for warning in warnings
    ]
    assert "private-marker" not in json.dumps(data)
    assert exported_rows(offline, data) == [
        ["Event Time", "Event Type", "Subscription Operation", "Subscriber User ID",
         "Subscriber User Name or email", "Metric ID", "Metric Name", "Initiating User ID",
         "Initiating User Name"],
        ["2026-01-01T02:00:00Z", EVENT_TYPE, "unsubscribe", "actor", "", "metric",
         "Synthetic metric", "actor", ""],
        ["2026-01-01T01:00:00Z", EVENT_TYPE, "subscribe", "actor", "", "metric",
         "Synthetic metric", "actor", ""],
    ]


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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    event = subscription_record(timestamp="fallback-time", targetUserLuid="target")
    event[field_name] = invalid
    activity_upstream.download_responses["/0"] = http_response(json.dumps(event), raw=True)
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.download_responses["/0"] = http_response(
        "\n \t\n" + json.dumps(fields) + "\n\n", raw=True,
    )
    data = request_activity_report(offline)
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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0},
                                                     {"path": OTHER_PATH, "size": 0}]})]
    activity_upstream.url_response = http_response({"files": entries})
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert_incomplete_analysis(data, 1, unsafe_effects)
    assert activity_upstream.downloads == ["/other"]
    assert data["log_count"] == 1
    assert OTHER_PATH in (offline.output / data["output_file"]).read_text()


@pytest.mark.parametrize("failure", [
    http_response("denied", 403), requests.exceptions.Timeout("synthetic URL timeout"),
    http_response("not-json", raw=True), http_response([]), http_response({}),
    http_response({"files": None}), http_response({"files": {}}), http_response({"files": []}),
], ids=["http", "timeout", "invalid-json", "non-object", "missing-files",
        "null-files", "non-list-files", "empty-files"])
def test_url_acquisition_failure_retains_zero_row_incomplete_analysis(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], failure: requests.Response | Exception,
) -> None:
    """Acquisition failure is not successful no-data or an error-only response."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.url_response = failure
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert_incomplete_analysis(data, 0, unsafe_effects)
    assert activity_upstream.downloads == []
    assert data["retrieval_ranges"][0]["complete"] is False
    assert data["log_count"] == 0


@pytest.mark.parametrize("failure", [
    http_response("unavailable", 503), requests.exceptions.Timeout("synthetic download timeout"),
], ids=["http", "timeout"])
@pytest.mark.parametrize("recover_sibling", [True, False], ids=["partial", "zero-recovered"])
def test_download_failure_marks_every_owner_and_retains_siblings(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], failure: requests.Response | Exception, recover_sibling: bool,
) -> None:
    """A shared failed file taints both owning chunks, but not an unrelated chunk."""
    activity_upstream.pages = [
        http_response({"files": [{"path": PATH, "size": 0}]}),
        http_response({"files": [{"path": PATH, "size": 0}]}),
        http_response({"files": [{"path": OTHER_PATH, "size": 0}] if recover_sibling else []}),
    ]
    activity_upstream.download_responses["/0"] = failure
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, end_date="2026-01-15", publish_datasources=True,
                                   acknowledge_replacement=True)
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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": OTHER_PATH, "size": 0}]})]
    activity_upstream.url_response = http_response({"files": [
        {"path": OTHER_PATH, "url": "https://download.invalid/other"},
    ]})
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, end_date="2026-01-15", publish_datasources=True,
                                   acknowledge_replacement=True)
    assert_incomplete_analysis(data, 1, unsafe_effects)
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, False, True]
    assert data["retrieval_ranges"][2]["warnings"] == []


@pytest.mark.parametrize("invalid_entry", [42, {"path": "/extra", "url": "https://download.invalid/extra"}])
def test_extra_or_invalid_url_entry_cannot_establish_complete_retrieval(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], invalid_entry: Any,
) -> None:
    """Even full requested coverage cannot hide an invalid or unexpected response entry."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.url_response = http_response({"files": [
        {"path": PATH, "url": "https://download.invalid/valid"}, invalid_entry,
    ]})
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert_incomplete_analysis(data, 1, unsafe_effects)
    assert activity_upstream.downloads == ["/valid"]


def test_duplicate_usable_url_retains_first_download_and_taints_only_shared_owners(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str],
) -> None:
    """Duplicate URL ambiguity blocks replacement without counting successful downloads as failed."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": [{"path": OTHER_PATH, "size": 0}]})]
    activity_upstream.url_response = http_response({"files": [
        {"path": PATH, "url": "https://download.invalid/first"},
        {"path": PATH, "url": "https://download.invalid/second"},
        {"path": OTHER_PATH, "url": "https://download.invalid/other"},
    ]})
    first_content = json.dumps(subscription_record(eventTime="2026-01-01T02:00:00Z",
                                                   subscriptionOperation="unsubscribe"))
    activity_upstream.download_responses["/first"] = http_response(first_content, raw=True)
    activity_upstream.download_responses["/second"] = http_response(
        json.dumps(subscription_record(eventTime="2026-01-01T03:00:00Z")), raw=True,
    )
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, end_date="2026-01-15", publish_datasources=True,
                                   acknowledge_replacement=True)
    assert_incomplete_analysis(data, 2, unsafe_effects)
    assert activity_upstream.requested_paths == [PATH, OTHER_PATH]
    assert activity_upstream.downloads == ["/first", "/other"]
    assert activity_upstream.downloads.count("/first") == 1
    assert "/second" not in activity_upstream.downloads
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, False, True]
    warning = f"Duplicate download URL entry for {PATH}"
    assert [state["warnings"] for state in data["retrieval_ranges"]] == [[warning], [warning], []]
    assert [item for item in data["results"]
            if item["message"].startswith("⚠️ Incomplete retrieval:")] == [
        {"success": False, "message": f"⚠️ Incomplete retrieval: {warning}"},
    ]
    assert data["log_count"] == 2
    assert data["failed_count"] == 0
    assert data["summary"] == "Incomplete retrieval: Downloaded 2 logs, analyzed 2 events"
    assert exported_rows(offline, data) == [
        ["Event Time", "Event Type", "Subscription Operation", "Subscriber User ID",
         "Subscriber User Name or email", "Metric ID", "Metric Name", "Initiating User ID",
         "Initiating User Name"],
        ["2026-01-01T02:00:00Z", EVENT_TYPE, "unsubscribe", "actor", "", "metric",
         "Synthetic metric", "actor", ""],
        ["2026-01-01T01:00:00Z", EVENT_TYPE, "subscribe", "actor", "", "metric",
         "Synthetic metric", "actor", ""],
    ]
    raw_logs = (offline.output / data["output_file"]).read_text()
    assert raw_logs.count(f"LOG FILE: {PATH}\n") == 1
    assert raw_logs.count(f"LOG FILE: {OTHER_PATH}\n") == 1
    assert first_content in raw_logs
    assert '"2026-01-01T03:00:00Z"' not in raw_logs


def test_reordered_url_entries_preserve_path_content_identity(offline: OfflineSafety,
                                                            activity_upstream: ActivityUpstream) -> None:
    """Reordering valid URL entries preserves complete retrieval and raw file attribution."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0},
                                                     {"path": OTHER_PATH, "size": 0}]})]
    activity_upstream.url_response = http_response({"files": [
        {"path": OTHER_PATH, "url": "https://download.invalid/other"},
        {"path": PATH, "url": "https://download.invalid/first"},
    ]})
    activity_upstream.download_responses["/first"] = http_response("", raw=True)
    data = request_activity_report(offline)
    assert data["retrieval_complete"] is True
    assert len(data["events_data"]) == 1
    raw_logs = (offline.output / data["output_file"]).read_text()
    assert f"LOG FILE: {OTHER_PATH}\n" in raw_logs
    assert f"LOG FILE: {PATH}\n" in raw_logs


@pytest.mark.parametrize("failure", [
    http_response("denied", 403), requests.exceptions.Timeout("synthetic timeout"),
    http_response("not-json", raw=True), http_response("", raw=True), http_response({}),
    http_response([]), http_response({"files": None}), http_response({"files": "invalid"}),
], ids=["later-403", "timeout", "invalid-json", "empty-body", "missing-paths",
        "non-object", "null-paths", "non-list-paths"])
def test_later_page_failure_retains_rows_and_blocks_unsafe_effects(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    monkeypatch: pytest.MonkeyPatch, failure: requests.Response | Exception,
    unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}], "pageToken": "next"}), failure]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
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
    first_page: dict[str, Any] = {"files": [{"path": PATH, "size": 0},
                                          {"path": unexpected_path, "size": 0}]}
    if later_page:
        first_page["pageToken"] = TOKEN
    activity_upstream.pages = [http_response(first_page)]
    if later_page:
        activity_upstream.pages.append(http_response({"files": [{"path": OTHER_PATH, "size": 0}]}))
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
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
    {}, {"files": None}, {"files": {}}, {"files": [42]},
    {"files": [""]}, {"files": [{"unexpected": PATH}]},
    {"files": [], "pageToken": 7}, {"files": [], "pageToken": "   "},
    {"files": [], "pageToken": False}, {"files": [], "pageToken": []},
], ids=["missing", "null", "object", "numeric-entry", "empty-entry", "missing-path",
        "bad-token", "whitespace-token", "boolean-token", "array-token"])
def test_invalid_first_page_is_not_successful_no_data(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, body: Any,
) -> None:
    activity_upstream.pages = [http_response(body), http_response({"files": []})]
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert data["retrieval_complete"] is False
    assert data["retrieval_status"] == "incomplete"
    assert data["publication_status"] == "blocked"
    assert "no " not in data["summary"].lower()
    assert data["retrieval_ranges"][0]["warnings"]
    assert activity_upstream.downloads == []


@pytest.mark.parametrize("terminal", [{}, {"pageToken": None}, {"pageToken": ""}],
                         ids=["missing-token", "null-token", "empty-token"])
def test_terminal_page_tokens_preserve_complete_retrieval(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, terminal: dict[str, Any],
) -> None:
    """Match the first-party loader's missing/null/empty terminal-token handling."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}], **terminal})]
    data = request_activity_report(offline)
    assert data["retrieval_complete"] is True
    assert data["retrieval_ranges"][0]["warnings"] == []
    assert len(activity_upstream.queries) == 1
    assert len(data["events_data"]) == 1


def test_explicit_empty_collection_is_complete_but_cannot_replace(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    monkeypatch: pytest.MonkeyPatch, unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [http_response({"files": []})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert unsafe_effects == []
    assert data["retrieval_complete"] is True
    assert data["retrieval_status"] == "complete"
    assert data["publication_status"] == "blocked"
    assert data["retrieval_ranges"][0]["warnings"] == []
    assert "no " in data["summary"].lower()
    assert activity_upstream.requested_paths == activity_upstream.downloads == []


@pytest.mark.parametrize("key", ["filePaths", "paths"])
@pytest.mark.parametrize("entries", [[], [{"path": PATH, "size": 0}]],
                         ids=["empty", "nonempty"])
def test_undocumented_collection_keys_are_rejected(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    monkeypatch: pytest.MonkeyPatch, unsafe_effects: list[str],
    key: str, entries: list[Any],
) -> None:
    activity_upstream.pages = [http_response({key: entries})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert_incomplete_analysis(data, 0, unsafe_effects)
    assert activity_upstream.requested_paths == activity_upstream.downloads == []


def test_documented_site_log_path_is_retrieved_without_changes(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
) -> None:
    """Accept the documented site/date/eventType layout with synthetic identifiers."""
    path = (f"pod=synthetic/siteLuid=log-site/y=2026/m=01/d=01/h=0/"
            f"eventType={EVENT_TYPE}/ActivityLog-synthetic.text")
    activity_upstream.pages = [http_response({"files": [{"path": path, "size": 100}]})]
    data = request_activity_report(offline)
    assert data["retrieval_complete"] is True
    assert activity_upstream.requested_paths == [path]
    assert len(data["events_data"]) == 1


def test_pages_and_date_chunks_deduplicate_normalized_paths_and_encode_tokens(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
) -> None:
    activity_upstream.pages = [
        http_response({"files": [{"path": PATH, "size": 0}], "pageToken": TOKEN}),
        http_response({"files": [{"path": PATH, "size": 0}, {"path": OTHER_PATH, "size": 0}]}),
        http_response({"files": [{"path": PATH, "size": 0}]}),
    ]
    data = request_activity_report(offline, end_date="2026-01-08")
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


@pytest.mark.parametrize("entry", [PATH, {"file": PATH}, {"filePath": PATH}])
def test_listing_requires_objects_with_path(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    monkeypatch: pytest.MonkeyPatch, unsafe_effects: list[str], entry: Any,
) -> None:
    """Undocumented entries cannot establish complete retrieval or permit replacement."""
    activity_upstream.pages = [http_response({"files": [entry, {"path": OTHER_PATH, "size": 0}]})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert_incomplete_analysis(data, 1, unsafe_effects)
    assert activity_upstream.requested_paths == [OTHER_PATH]


def test_one_failed_range_does_not_discard_later_successful_range(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [http_response("unavailable", 503), http_response({"files": [{"path": PATH, "size": 0}]})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, end_date="2026-01-08", publish_datasources=True,
                                   acknowledge_replacement=True)
    assert unsafe_effects == []
    assert len(data["events_data"]) == 1
    assert data["retrieval_complete"] is False
    assert [state["complete"] for state in data["retrieval_ranges"]] == [False, True]
    assert data["publication_status"] == "blocked"


def test_page_limit_is_explicitly_incomplete_and_preserves_paths(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
) -> None:
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}], "pageToken": "next"})]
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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.empty_logs = True
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert unsafe_effects == []
    assert data["events_data"] == []
    assert data["publication_status"] == "blocked"
    assert data["hyper_file"] is None


@pytest.mark.parametrize("publish, expected", [
    (False, "not_requested"), (True, "succeeded"), ("on", "succeeded"),
])
def test_complete_nonempty_outcome(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    publish: bool | str, expected: str,
) -> None:
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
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
    acknowledgement = {"acknowledge_replacement": True} if publish else {}
    data = request_activity_report(offline, publish_datasources=publish, **acknowledgement)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == expected
    assert len(extracted) == 1
    assert len(published) == int(expected == "succeeded")


@pytest.mark.parametrize("lookup", ["users", "definitions", "metric"])
@pytest.mark.parametrize("failure", [
    http_response("unavailable", 503), requests.exceptions.Timeout("synthetic lookup timeout"),
    http_response("invalid", raw=True),
], ids=["http", "timeout", "malformed"])
def test_enrichment_failures_warn_without_blocking_complete_publication(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], lookup: str, failure: requests.Response | Exception,
) -> None:
    """Name lookup failures are warnings, not missing source events or publication guards."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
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
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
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
                return http_response('<tsResponse xmlns="http://tableau.com/api">'
                                '<pagination totalAvailable="1001"/><users>' + users
                                + '</users></tsResponse>', raw=True)
            return http_response("unavailable", 503)
        return dispatch(request)

    offline.dispatch = user_pages
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert pages == ["1", "2"]
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "succeeded"
    assert unsafe_effects == ["extraction", "publication"]
    assert any(not item["success"] and "users" in item["message"].lower()
               for item in data["results"])


@pytest.mark.parametrize("failure", [http_response("denied", 401),
                                      requests.exceptions.Timeout("synthetic auth timeout")],
                         ids=["http", "timeout"])
def test_tableau_auth_failure_blocks_publication_but_retains_complete_analysis(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    unsafe_effects: list[str], failure: requests.Response | Exception,
) -> None:
    """Failed enrichment credentials cannot erase complete rows or reach publication."""
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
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
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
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
    activity_upstream.pages = [http_response({"files": []}), http_response({"files": [{"path": PATH, "size": 0}]})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    data = request_activity_report(offline, end_date="2026-01-08", publish_datasources=True,
                                   acknowledge_replacement=True)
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
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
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
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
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
    if stage == "publication":
        assert "Remote outcome is unknown; verify before retrying." in data["publication_message"]
        assert "unchanged" not in data["publication_message"].lower()
    else:
        assert "Remote outcome is unknown" not in data["publication_message"]


@pytest.mark.parametrize("dates", [
    {"start_date": ""}, {"end_date": ""}, {"start_date": "not-a-date"},
])
def test_invalid_dates_rejected_before_effects(offline: OfflineSafety, dates: dict[str, str]) -> None:
    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, **dates},
    )
    assert response.status_code == 400
    assert response.get_json()["success"] is False
    assert list(offline.output.iterdir()) == []


@pytest.mark.parametrize("publishing", [True, "on"])
@pytest.mark.parametrize("result", [
    None, {}, [], "invalid", {"success": "true"}, {"success": 1},
    {"success": True}, {"success": False},
], ids=["none", "empty-dict", "list", "string", "string-success", "numeric-success",
        "missing-row-count", "missing-error"])
def test_invalid_extract_result_retains_activity_without_publication(
    offline: OfflineSafety, activity_upstream: ActivityUpstream,
    monkeypatch: pytest.MonkeyPatch, unsafe_effects: list[str], publishing: bool | str,
    result: Any,
) -> None:
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", lambda *args: result)
    data = request_activity_report(
        offline, publish_datasources=publishing, acknowledge_replacement=True,
    )
    assert data["retrieval_complete"] is True
    assert len(data["events_data"]) == 1
    assert len(exported_rows(offline, data)) == 2
    assert (offline.output / data["output_file"]).is_file()
    assert data["publication_status"] == "failed"
    assert "extraction failed" in data["publication_message"]
    assert "invalid result" in data["publication_message"]
    assert "Remote outcome is unknown" not in data["publication_message"]
    assert data["hyper_file"] is None
    assert data["published_datasources"] == unsafe_effects == []


def test_native_unavailable_is_blocked_with_reason(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, unsafe_effects: list[str],
) -> None:
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    data = request_activity_report(offline, publish_datasources=True, acknowledge_replacement=True)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "blocked"
    assert "tableauhyperapi" in data["publication_message"]
    assert unsafe_effects == []
    assert len(exported_rows(offline, data)) == 2


@pytest.mark.parametrize("publish", [True, False])
def test_early_empty_analysis_has_consistent_outcome_keys(
    offline: OfflineSafety, activity_upstream: ActivityUpstream, publish: bool,
) -> None:
    activity_upstream.pages = [http_response({"files": []})]
    acknowledgement = {"acknowledge_replacement": True} if publish else {}
    data = request_activity_report(offline, publish_datasources=publish, **acknowledgement)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == ("blocked" if publish else "not_requested")
    assert data.get("publication_message") == (
        "Publication blocked: retrieval must be complete and contain rows" if publish else None)
    assert data.get("log_count") == data.get("failed_count") == 0
    assert data.get("unique_users") == data.get("unique_metrics") == 0
    assert "csv_file" in data and data["csv_file"] is None
    assert "output_file" in data and data["output_file"] is None
