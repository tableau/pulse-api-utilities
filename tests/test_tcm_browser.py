from __future__ import annotations

import csv
import json
from pathlib import Path
import threading
from typing import Any

import pytest
import requests
from playwright.sync_api import Page, expect

from conftest import OfflineSafety
from tcm_test_support import (
    ActivityUpstream, EVENT_TYPE, OTHER_PATH, PATH, PAYLOAD, TOKEN,
    http_response,
)


pytestmark = pytest.mark.browser


TABLE_HEADERS = [
    "Event Time", "Event Type", "Subscription Operation", "Subscriber User ID",
    "Subscriber User Name", "Metric ID", "Metric Name", "Initiating User ID",
    "Initiating User Name", "Event ID", "Action", "Definition ID", "Definition Name",
    "Datasource ID", "Subpage", "Embedding Web Component",
]
DOWNLOAD_HEADERS = [*TABLE_HEADERS[:4], "Subscriber User Name or email", *TABLE_HEADERS[5:]]
EVENT_FIELDS = [
    "event_time", "event_type", "subscription_operation", "subscriber_user_id",
    "subscriber_user_name", "metric_id", "metric_name", "initiating_user_id",
    "initiating_user_name", "event_id", "action", "definition_id", "definition_name",
    "datasource_id", "subpage", "embedding_web_component",
]


@pytest.fixture
def captured_extraction(
    offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[Any, ...]]:
    """Capture the native boundary without creating or publishing a Hyper file."""
    captured: list[tuple[Any, ...]] = []

    def extraction(*args: Any) -> dict[str, Any]:
        captured.append(args)
        return {"success": True, "row_count": len(args[0])}

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    return captured


def browser_export(page: Page) -> list[list[str]]:
    """Parse the actual browser-generated tab-delimited download."""
    with page.expect_download() as pending:
        page.get_by_role("button", name="📥 Download CSV", exact=True).click()
    download = pending.value
    assert download.failure() is None
    assert download.suggested_filename.startswith("tcm_subscription_events_")
    assert download.suggested_filename.endswith(".csv")
    with Path(download.path()).open(newline="", encoding="utf-8") as exported:
        return list(csv.reader(exported, delimiter="\t"))


def open_form(page: Page, live_server: str) -> None:
    """Fill the real form with synthetic credentials and an explicit date range."""
    page.goto(live_server)
    page.locator(".tab-button[onclick=\"showTab('tcm-logs')\"]").click()
    form = page.locator("#tcmLogsForm")
    for name, value in PAYLOAD.items():
        field = form.locator(f'[name="{name}"]')
        if name == "date_range_type":
            field.select_option(value)
        else:
            field.fill(value)


def submit(page: Page, live_server: str) -> dict[str, Any]:
    """Submit through fetch and return the actual Flask response."""
    with page.expect_response(f"{live_server}/tcm-activity-logs") as pending:
        page.get_by_role("button", name="📋 Fetch Activity Logs", exact=True).click()
    assert pending.value.status == 200
    data = pending.value.json()
    assert data["success"] is True
    expect(page.locator("#progress")).not_to_contain_text("Fetching")
    return data


@pytest.mark.parametrize("failure", ["pagination", "download"])
def test_partial_retrieval_warns_and_downloads_recovered_rows(
    offline_page: tuple[Page, list[str]], live_server: str,
    activity_upstream: ActivityUpstream, failure: str,
) -> None:
    """Real partial responses retain the expanded table and browser download."""
    page, _ = offline_page
    if failure == "pagination":
        activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}], "pageToken": TOKEN}),
                                   http_response({}, status=503)]
    else:
        activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0},
                                                         {"path": OTHER_PATH, "size": 0}]})]
        activity_upstream.download_responses["/1"] = http_response("unavailable", status=503, raw=True)
    open_form(page, live_server)
    page.locator("#tcm_publish_datasources").check()
    page.locator("#tcm_project_name").fill("Synthetic project")
    data = submit(page, live_server)
    assert data["retrieval_complete"] is False
    assert data["publication_status"] == "blocked"
    warning = page.get_by_role("alert")
    expect(warning).to_be_visible()
    expect(warning).to_contain_text("Incomplete retrieval")
    for state in data["retrieval_ranges"]:
        for value in [state["event_type"], state["start"], state["end"], *state["warnings"]]:
            expect(warning).to_contain_text(value)
    expect(page.locator("#progress")).to_contain_text("Incomplete retrieval")
    expect(page.locator("#progress")).not_to_contain_text("successfully")
    expect(page.locator("#tcmPublicationStatus")).to_contain_text(data["publication_message"])
    expect(page.locator("#eventsTable tbody tr")).to_have_count(1)
    expected = ["2026-01-01T01:00:00Z", EVENT_TYPE, "subscribe", "actor", "", "metric",
                "Synthetic metric", "actor", "", "", "", "", "", "", "", ""]
    assert page.locator("#eventsTable tbody tr td").all_text_contents() == expected
    with page.expect_download() as pending:
        page.get_by_role("button", name="📥 Download CSV", exact=True).click()
    download = pending.value
    assert download.failure() is None
    with Path(download.path()).open(newline="") as exported:
        rows = list(csv.reader(exported, delimiter="\t"))
    assert rows == [["Event Time", "Event Type", "Subscription Operation", "Subscriber User ID",
                     "Subscriber User Name or email", "Metric ID", "Metric Name",
                     "Initiating User ID", "Initiating User Name", "Event ID", "Action",
                     "Definition ID", "Definition Name", "Datasource ID", "Subpage",
                     "Embedding Web Component"], expected]
    page.set_viewport_size({"width": 320, "height": 800})
    assert warning.evaluate("el => el.scrollWidth <= el.clientWidth")


@pytest.mark.parametrize("complete", [True, False], ids=["complete-empty", "incomplete-empty"])
def test_empty_retrieval_is_distinct_and_clears_previous_download(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, complete: bool,
) -> None:
    """Clear recovered data immediately on resubmit, including while fetch is pending."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    open_form(page, live_server)
    submit(page, live_server)
    assert len(page.evaluate("window.tcmEventsData")) == 1
    activity_upstream.pages = [http_response({"files": []}) if complete else http_response({}, status=503)]
    dispatch = offline.dispatch
    assert dispatch is not None
    entered, release = threading.Event(), threading.Event()

    def delayed(request: requests.PreparedRequest) -> requests.Response | None:
        """Hold the upstream response so the browser's clearing state is observable."""
        if request.method == "GET" and "/activitylog" in (request.url or ""):
            entered.set()
            assert release.wait(10), "Browser did not release the pending retrieval"
        return dispatch(request)

    offline.dispatch = delayed
    try:
        with page.expect_response(f"{live_server}/tcm-activity-logs") as pending:
            page.get_by_role("button", name="📋 Fetch Activity Logs", exact=True).click()
            assert entered.wait(5)
            expect(page.get_by_role("button", name="📥 Download CSV", exact=True)).to_have_count(0)
            assert page.evaluate("window.tcmEventsData || []") == []
            release.set()
        data = pending.value.json()
    finally:
        release.set()
    assert data["retrieval_complete"] is complete
    assert data["events_data"] == []
    expect(page.locator("#progress")).not_to_contain_text("Fetching")
    expect(page.get_by_role("alert")).to_have_count(0 if complete else 1)
    expect(page.locator("#copyResults")).to_contain_text(
        "No metric_subscription_change logs found" if complete else "Incomplete retrieval")
    expect(page.locator("#progress")).to_contain_text(
        "successfully" if complete else "Incomplete retrieval")
    expect(page.locator("#tcmPublicationStatus")).to_contain_text("not_requested")
    expect(page.locator("#eventsTable")).to_have_count(0)
    assert page.evaluate("window.tcmEventsData || []") == []
    dialogs: list[str] = []
    page.on("dialog", lambda dialog: (dialogs.append(dialog.message), dialog.dismiss()))
    page.evaluate("downloadEventsCSV()")
    assert dialogs == ["No events data available to download"]


def test_sparse_upstream_row_renders_literal_text_and_preserves_download(
    offline_page: tuple[Page, list[str]], live_server: str,
    activity_upstream: ActivityUpstream,
) -> None:
    """Sparse log values stay inert in the real table without sanitizing the export."""
    page, _ = offline_page
    marker = '<img src=data:, onerror=window.rowExecuted=true>'
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.download_responses["/0"] = http_response(json.dumps({
        "eventType": EVENT_TYPE, "subscriptionOperation": marker,
    }), raw=True)
    open_form(page, live_server)
    data = submit(page, live_server)
    expected = ["", EVENT_TYPE, marker, "", "", "", "", "", "", "", "", "", "", "", "", ""]
    assert data["retrieval_complete"] is True
    assert data["events_data"][0]["subscription_operation"] == marker
    expect(page.locator("#eventsTable tbody tr")).to_have_count(1)
    assert page.locator("#eventsTable tbody tr td").all_text_contents() == expected
    expect(page.locator("#copyResults img")).to_have_count(0)
    assert page.evaluate("typeof window.rowExecuted") == "undefined"
    assert page.evaluate("window.tcmEventsData[0].subscription_operation") == marker
    with page.expect_download() as pending:
        page.get_by_role("button", name="📥 Download CSV", exact=True).click()
    download = pending.value
    assert download.failure() is None
    with Path(download.path()).open(newline="") as exported:
        rows = list(csv.reader(exported, delimiter="\t"))
    assert len(rows) == 2
    assert rows[1] == expected


def test_expanded_table_fields_are_literal_and_match_outputs(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, captured_extraction: list[tuple[Any, ...]],
) -> None:
    """All appended values remain inert text across the connected workflow."""
    page, _ = offline_page
    marker = '<svg onload="window.expandedExecuted=true"></svg>'
    values = [f"{label}: {marker}" for label in ["event", "action", "definition", "name",
                                               "datasource", "subpage", "embedding"]]
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.download_responses["/0"] = http_response(json.dumps({
        "eventType": EVENT_TYPE, "eventTime": "2026-01-01T01:00:00+00:00",
        "subscriptionOperation": "subscribe", "actorUserLuid": "actor",
        "initiatingUserLuid": "not-the-actor", "subscriberUserLuid": "subscriber",
        "scopedMetricId": "metric", "metricName": "Recorded metric",
        "eventId": values[0], "action": values[1], "definitionId": values[2],
        "definitionName": values[3], "dataSourceId": values[4], "subpage": values[5],
        "embeddingWebComponent": values[6],
    }), raw=True)
    open_form(page, live_server)
    data = submit(page, live_server)
    expected = ["2026-01-01T01:00:00+00:00", EVENT_TYPE, "subscribe", "subscriber", "",
                "metric", "Recorded metric", "actor", "", *values]
    assert page.locator("#eventsTable thead th").all_text_contents() == TABLE_HEADERS
    expect(page.locator('#eventsTable thead th[scope="col"]')).to_have_count(7)
    assert page.locator("#eventsTable tbody tr td").all_text_contents() == expected
    expect(page.locator("#copyResults svg")).to_have_count(0)
    assert page.evaluate("typeof window.expandedExecuted") == "undefined"
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as exported:
        server_rows = list(csv.reader(exported, delimiter="\t"))
    assert server_rows == [DOWNLOAD_HEADERS, expected]
    assert browser_export(page) == server_rows
    rows, columns, path, table = captured_extraction[0]
    assert len(captured_extraction) == 1
    assert rows == [dict(zip(EVENT_FIELDS, expected))]
    assert columns == [(header, "text", field) for header, field in zip(TABLE_HEADERS, EVENT_FIELDS)]
    assert table == "Subscription_Events"
    assert Path(path).parent == offline.output
    assert data["published_datasources"] == []


@pytest.mark.parametrize("value", ["left\tright", "left\nright", "left\rright",
                                       "left\r\nright", '"left"right'])
def test_browser_tsv_preserves_special_characters_in_legacy_and_new_fields(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, value: str,
) -> None:
    """Use independent literals as well as server parity to catch shared data loss."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.download_responses["/0"] = http_response(json.dumps({
        "eventType": EVENT_TYPE, "subscriptionOperation": value, "metricName": value,
        "eventId": value, "action": value, "definitionId": value, "definitionName": value,
        "dataSourceId": value, "subpage": value, "embeddingWebComponent": value,
    }), raw=True)
    open_form(page, live_server)
    data = submit(page, live_server)
    expected = ["", EVENT_TYPE, value, "", "", "", value, "", "",
                value, value, value, value, value, value, value]
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as exported:
        server_rows = list(csv.reader(exported, delimiter="\t"))
    assert server_rows == [DOWNLOAD_HEADERS, expected]
    assert browser_export(page) == [DOWNLOAD_HEADERS, expected]


def test_unsorted_events_preview_100_but_export_and_extract_all_101(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, captured_extraction: list[tuple[Any, ...]],
) -> None:
    """Preserve source timestamps and stable ties without truncating full outputs."""
    page, _ = offline_page
    times = ["", "2026-01-01T00:50:00+00:00", "2026-01-01T00:50:00+00:00",
             *[f"2026-01-01T00:{minute:02d}:00Z" for minute in range(49)],
             *[f"2026-01-01T01:{minute:02d}:00Z" for minute in range(49)]]
    events = [{"eventType": EVENT_TYPE, "eventId": f"event-{index}", "eventTime": time,
               "action": None} for index, time in enumerate(times)]
    del events[0]["eventTime"]
    expected_source = [[time, EVENT_TYPE, "", "", "", "", "", "", "", f"event-{index}",
                        "", "", "", "", "", ""] for index, time in enumerate(times)]
    expected_sorted = [*reversed(expected_source[52:]), expected_source[1], expected_source[2],
                       *reversed(expected_source[3:52]), expected_source[0]]
    assert len(events) == len(expected_sorted) == 101
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.download_responses["/0"] = http_response(
        "\n".join(json.dumps(event) for event in events), raw=True)
    open_form(page, live_server)
    data = submit(page, live_server)
    expect(page.locator("#eventsTable tbody tr")).to_have_count(100)
    assert page.locator("#eventsTable tbody tr").evaluate_all(
        "rows => rows.map(row => Array.from(row.cells, cell => cell.textContent))"
    ) == expected_sorted[:100]
    expect(page.locator("#copyResults")).to_contain_text("Showing first 100 of 101 events")
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as exported:
        server_rows = list(csv.reader(exported, delimiter="\t"))
    assert server_rows == [DOWNLOAD_HEADERS, *expected_sorted]
    assert browser_export(page) == server_rows
    assert len(captured_extraction) == 1
    assert captured_extraction[0][0] == [dict(zip(EVENT_FIELDS, row)) for row in expected_source]
    assert data["events_analyzed"] == 101


@pytest.mark.browser_context_args(timezone_id="America/Los_Angeles")
@pytest.mark.parametrize("times, order", [
    (["2026-01-01T10:00:00+01:00", "2026-01-01T10:00:00-01:00",
      "2026-01-01T11:00:00Z", "2026-01-01T11:00:00", "", "not-a-timestamp",
      "2026-01-01T12:00:00+01:00", None, 0, False],
     [1, 2, 3, 6, 0, 4, 5, 7, 8, 9]),
    (["2026-02-30T23:00:00Z", "2026-01-01", "2026-01-01T24:00:00Z",
      "2026-01-01T12:00:00+24:00", "2026-01-01T11:00:00.000001Z",
      "2026-01-01T12:00:00.000001+01:00", "2026-01-01T11:00:00.000002",
      "2026-01-01T11:00:00Zgarbage", "2026-01-01T11:00:00.1234567Z",
      "0000-01-01T00:00:00Z", "2026-01-01 11:00:00Z",
      "2026-01-01T11:00:00.001Z", "2026-01-01T12:00:00.001999+01:00"],
     [11, 12, 4, 5, 6, 0, 1, 2, 3, 7, 8, 9, 10]),
], ids=["offsets-ties-and-unavailable", "shared-format-and-millisecond-ties"])
def test_timestamp_instant_order_matches_table_and_both_exports(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, captured_extraction: list[tuple[Any, ...]],
    times: list[Any], order: list[int],
) -> None:
    """Exercise actual source text, independent expected order, and every output boundary."""
    page, _ = offline_page
    events = [{"eventType": EVENT_TYPE, "eventId": f"event-{index}", "eventTime": time}
              for index, time in enumerate(times)]
    for event in events:
        if event["eventTime"] is None:
            del event["eventTime"]
    source = [[time if isinstance(time, str) else "" if time is None else json.dumps(time),
               EVENT_TYPE, "", "", "", "", "", "", "", f"event-{index}", "", "", "", "", "", ""]
              for index, time in enumerate(times)]
    expected = [source[index] for index in order]
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    activity_upstream.download_responses["/0"] = http_response(
        "\n".join(json.dumps(event) for event in events), raw=True)
    open_form(page, live_server)
    data = submit(page, live_server)
    table = page.locator("#eventsTable tbody tr").evaluate_all(
        "rows => rows.map(row => Array.from(row.cells, cell => cell.textContent))")
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as exported:
        server_rows = list(csv.reader(exported, delimiter="\t"))
    browser_rows = browser_export(page)
    assert {"table": table, "server": server_rows[1:], "browser": browser_rows[1:]} == {
        "table": expected, "server": expected, "browser": expected,
    }
    assert server_rows[0] == browser_rows[0] == DOWNLOAD_HEADERS
    assert data["events_data"] == [dict(zip(EVENT_FIELDS, row)) for row in source]
    assert captured_extraction[0][0] == [dict(zip(EVENT_FIELDS, row)) for row in source]
    assert data["events_analyzed"] == len(times)


def test_upstream_warning_is_literal_text(
    offline_page: tuple[Page, list[str]], live_server: str,
    activity_upstream: ActivityUpstream,
) -> None:
    """Upstream errors must not become executable markup in any TCM warning."""
    page, _ = offline_page
    marker = '<svg onload="window.warningExecuted=true"></svg>'
    activity_upstream.pages = [RuntimeError(marker)]
    open_form(page, live_server)
    submit(page, live_server)
    expect(page.get_by_role("alert")).to_contain_text(marker)
    expect(page.locator("#copyResults svg")).to_have_count(0)
    assert page.evaluate("window.warningExecuted || false") is False
