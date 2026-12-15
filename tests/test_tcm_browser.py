from __future__ import annotations

import csv
import json
from pathlib import Path
import re
import threading
from typing import Any

import pytest
import requests
from playwright.sync_api import Dialog, Page, Request, expect

from conftest import OfflineSafety
from tcm_test_support import (
    ActivityUpstream, EVENT_TYPE, OTHER_PATH, PATH, PAYLOAD, TOKEN,
    http_response,
)


pytestmark = pytest.mark.browser


def open_form(page: Page, live_server: str, *, default_dates: bool = False) -> None:
    """Fill synthetic credentials, using explicit dates unless testing the default."""
    page.goto(live_server)
    page.locator(".tab-button[onclick=\"showTab('tcm-logs')\"]").click()
    form = page.locator("#tcmLogsForm")
    for name, value in PAYLOAD.items():
        if default_dates and name in {"date_range_type", "start_date", "end_date"}:
            continue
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


def enable_publishing_with_target(page: Page) -> None:
    """Enable publishing with synthetic target values that exercise normalization."""
    page.locator("#tcm_publish_datasources").check()
    page.locator("#tcm_tableau_server").fill("https://tableau.invalid///")
    page.locator("#tcm_project_name").fill("  Synthetic project  ")
    page.locator("#tcm_datasource_prefix").fill("  Synthetic prefix  ")


def download_rows(page: Page) -> list[list[str]]:
    """Download the browser export and parse its tab-delimited rows."""
    with page.expect_download() as pending:
        page.get_by_role("button", name="📥 Download CSV", exact=True).click()
    assert pending.value.failure() is None
    with Path(pending.value.path()).open(newline="") as exported:
        return list(csv.reader(exported, delimiter="\t"))


def test_cancel_replacement_preserves_previous_results_without_side_effects(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancel replacement without submitting or losing previous rows and downloads."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    open_form(page, live_server)
    submit(page, live_server)
    previous_html = page.locator("#copyResults").inner_html()
    previous_progress = page.locator("#progress").inner_text()
    previous_data = page.evaluate("window.tcmEventsData")
    previous_download = download_rows(page)
    enable_publishing_with_target(page)
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    upstream_calls: list[str] = []
    dispatch = offline.dispatch
    assert dispatch is not None

    def record_upstream(request: requests.PreparedRequest) -> requests.Response | None:
        """Record upstream calls while preserving the synthetic response dispatcher."""
        upstream_calls.append(f"{request.method} {request.url}")
        return dispatch(request)

    offline.dispatch = record_upstream
    posts: list[Request] = []
    page.on("request", lambda request: posts.append(request) if request.method == "POST" else None)
    dialogs: list[str] = []

    def cancel(dialog: Dialog) -> None:
        """Capture and dismiss the native replacement confirmation."""
        assert dialog.type == "confirm"
        dialogs.append(dialog.message)
        dialog.dismiss()

    page.once("dialog", cancel)
    page.get_by_role("button", name="📋 Fetch Activity Logs", exact=True).click()
    assert len(dialogs) == 1, "Publishing must ask for native confirmation before any POST"
    assert posts == []
    assert upstream_calls == []
    assert offline.violations == []
    assert page.locator("#copyResults").inner_html() == previous_html
    assert page.locator("#progress").inner_text() == previous_progress
    assert page.evaluate("window.tcmEventsData") == previous_data
    assert download_rows(page) == previous_download


@pytest.mark.parametrize("date_range", ["custom", "last_7_days"])
def test_accept_replacement_confirms_submitted_target_and_date_scope(
    offline_page: tuple[Page, list[str]], live_server: str,
    activity_upstream: ActivityUpstream, date_range: str,
) -> None:
    """Confirm the exact replacement target and scope before sending boolean opt-in."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]}),
                               http_response({"files": []})]
    open_form(page, live_server, default_dates=date_range == "last_7_days")
    enable_publishing_with_target(page)
    if date_range == "custom":
        page.locator("#tcm_end_date").fill("2026-01-03")
    posts: list[Request] = []
    page.on("request", lambda request: posts.append(request) if request.method == "POST" else None)
    dialogs: list[str] = []

    def accept(dialog: Dialog) -> None:
        """Capture and accept the native replacement confirmation."""
        assert dialog.type == "confirm"
        dialogs.append(dialog.message)
        dialog.accept()

    page.once("dialog", accept)
    with page.expect_response(f"{live_server}/tcm-activity-logs") as pending:
        page.get_by_role("button", name="📋 Fetch Activity Logs", exact=True).click()
    assert len(dialogs) == 1, "Publishing must describe the replacement before submitting"
    message = dialogs[0]
    for value in ["https://tableau.invalid", "synthetic-site", "Synthetic project",
                  "Synthetic prefix - Subscription Events", EVENT_TYPE]:
        assert value in message
    assert "https://tableau.invalid/" not in message
    assert "  Synthetic" not in message
    assert "Replace the existing datasource contents? This does not append data." in message
    assert "Existing history is replaced with only the selected types and date range." in message
    assert "Subscription-only reports may require Event Type filters." in message
    if date_range == "custom":
        assert "2026-01-01" in message
        assert "2026-01-03" in message
    else:
        assert "Last 7 Days (calculated by the server when submitted)" in message
        assert not re.search(r"\d{4}-\d{2}-\d{2}", message)
    assert len(posts) == 1
    payload = posts[0].post_data_json
    assert payload["publish_datasources"] is True
    assert payload["acknowledge_replacement"] is True
    assert payload["date_range_type"] == date_range
    if date_range == "custom":
        assert payload["start_date"] == "2026-01-01"
        assert payload["end_date"] == "2026-01-03"
    assert payload["site_luid"] == "log-site"
    assert payload["tableau_server"] == "https://tableau.invalid"
    assert payload["tableau_site_id"] == "synthetic-site"
    assert payload["project_name"] == "Synthetic project"
    assert payload["datasource_prefix"] == "Synthetic prefix"
    assert pending.value.status == 200
    assert pending.value.json()["retrieval_complete"] is True
    expect(page.locator("#progress")).to_have_text(
        "Activity logs analyzed; datasource publication was blocked.")
    assert all(query["eventType"] == [EVENT_TYPE] for query in activity_upstream.queries)


@pytest.fixture
def successful_extraction(
    offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[Any, ...]]:
    """Capture successful extraction inputs without invoking native Hyper code."""
    extracted: list[tuple[Any, ...]] = []

    def extraction(*args: Any) -> dict[str, Any]:
        """Record extraction inputs and return a synthetic successful result."""
        extracted.append(args)
        return {"success": True, "row_count": len(args[0])}

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    return extracted


def assert_retained_events(page: Page, data: dict[str, Any]) -> None:
    """Check retained event rows, browser data, and the parsed browser download."""
    expect(page.locator("#eventsTable tbody tr")).to_have_count(1)
    expected = ["2026-01-01T01:00:00Z", EVENT_TYPE, "subscribe", "actor", "", "metric",
                "Synthetic metric", "actor", ""]
    assert page.locator("#eventsTable tbody tr td").all_text_contents() == expected
    assert page.evaluate("window.tcmEventsData") == data["events_data"]
    assert download_rows(page)[1:] == [expected]


def test_successful_acknowledged_publication_retains_retrieval_and_download(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    successful_extraction: list[tuple[Any, ...]],
) -> None:
    """Publish once to the acknowledged target while retaining retrieved downloads."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    published: list[tuple[Any, ...]] = []

    def publication(*args: Any) -> dict[str, Any]:
        """Capture the remote target and return synthetic publication success."""
        published.append(args)
        return {"success": True, "datasource_id": "synthetic-datasource"}

    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    open_form(page, live_server)
    enable_publishing_with_target(page)
    posts: list[Request] = []
    page.on("request", lambda request: posts.append(request) if request.method == "POST" else None)
    page.once("dialog", lambda dialog: dialog.accept())
    data = submit(page, live_server)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "succeeded"
    expect(page.locator("#progress")).to_have_text(
        "Activity logs analyzed and datasource published successfully.")
    expect(page.get_by_role("alert")).to_have_count(0)
    expect(page.locator("#tcmPublicationStatus")).to_have_class("result-item tcm-status")
    expect(page.locator("#tcmPublicationStatus")).to_contain_text(data["publication_status"])
    expect(page.locator("#tcmPublicationStatus")).to_contain_text(data["publication_message"])
    assert_retained_events(page, data)
    assert len(posts) == len(successful_extraction) == len(activity_upstream.queries) == 1
    assert activity_upstream.requested_paths == [PATH]
    assert activity_upstream.downloads == ["/0"]
    rows, _columns, path, table = successful_extraction[0]
    assert rows == data["events_data"]
    assert table == "Subscription_Events"
    assert Path(path).parent == offline.output
    assert published == [(
        "https://tableau.invalid", "site", "auth", "Synthetic project",
        "Synthetic prefix - Subscription Events", path, "3.19",
    )]
    assert len(data["published_datasources"]) == 1


def test_extraction_failure_retains_retrieval_without_remote_publication(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Retain retrieved downloads after extraction fails without attempting publication."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    extracted: list[tuple[Any, ...]] = []
    published: list[tuple[Any, ...]] = []

    def extraction(*args: Any) -> dict[str, Any]:
        """Capture extraction inputs and fail before any remote publication."""
        extracted.append(args)
        return {"success": False, "error": "synthetic extraction failure"}

    def publication(*args: Any) -> dict[str, Any]:
        """Record any unexpected remote publication attempt."""
        published.append(args)
        return {"success": True, "datasource_id": "synthetic-datasource"}

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    open_form(page, live_server)
    enable_publishing_with_target(page)
    posts: list[Request] = []
    page.on("request", lambda request: posts.append(request) if request.method == "POST" else None)
    page.once("dialog", lambda dialog: dialog.accept())
    data = submit(page, live_server)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "failed"
    expect(page.locator("#progress")).to_have_text(
        "Activity logs analyzed; datasource publication failed.")
    expect(page.get_by_role("alert")).to_have_count(1)
    expect(page.get_by_role("alert")).to_have_attribute("id", "tcmPublicationStatus")
    expect(page.get_by_role("alert")).to_have_class(re.compile(r"\btcm-warning\b"))
    expect(page.locator("#tcmPublicationStatus")).to_contain_text(data["publication_status"])
    expect(page.locator("#tcmPublicationStatus")).to_contain_text(data["publication_message"])
    expect(page.locator("#tcmPublicationStatus")).to_contain_text("synthetic extraction failure")
    expect(page.locator("#tcmPublicationStatus")).not_to_contain_text("Remote outcome is unknown")
    assert_retained_events(page, data)
    assert len(posts) == len(extracted) == len(activity_upstream.queries) == 1
    assert activity_upstream.requested_paths == [PATH]
    assert activity_upstream.downloads == ["/0"]
    rows, _columns, path, table = extracted[0]
    assert rows == data["events_data"]
    assert table == "Subscription_Events"
    assert Path(path).parent == offline.output
    assert published == []
    assert data["published_datasources"] == []


@pytest.mark.parametrize("failure", [
    {"success": False, "error": "synthetic publication failure"},
    RuntimeError("synthetic publication exception"),
    requests.Timeout("synthetic publication timeout"),
], ids=["failure-result", "exception", "timeout"])
def test_attempted_remote_failure_retains_retrieval_and_download(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream, monkeypatch: pytest.MonkeyPatch,
    successful_extraction: list[tuple[Any, ...]], failure: dict[str, Any] | Exception,
) -> None:
    """Warn of an unknown remote outcome without retrying or losing retrieved rows."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    published: list[tuple[Any, ...]] = []

    def publication(*args: Any) -> dict[str, Any]:
        """Capture the remote attempt and return or raise the supplied failure."""
        published.append(args)
        if isinstance(failure, Exception):
            raise failure
        return failure

    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    open_form(page, live_server)
    enable_publishing_with_target(page)
    posts: list[Request] = []
    page.on("request", lambda request: posts.append(request) if request.method == "POST" else None)
    page.once("dialog", lambda dialog: dialog.accept())
    data = submit(page, live_server)
    assert data["retrieval_complete"] is True
    assert data["publication_status"] == "failed"
    expect(page.locator("#progress")).to_have_text(
        "Activity logs analyzed; datasource publication failed.")
    expect(page.get_by_role("alert")).to_have_count(1)
    expect(page.get_by_role("alert")).to_have_attribute("id", "tcmPublicationStatus")
    expect(page.get_by_role("alert")).to_have_class(re.compile(r"\btcm-warning\b"))
    expect(page.locator("#tcmPublicationStatus")).to_contain_text(data["publication_status"])
    expect(page.locator("#tcmPublicationStatus")).to_contain_text(data["publication_message"])
    expect(page.locator("#tcmPublicationStatus")).to_contain_text("Remote outcome is unknown")
    expect(page.locator("#tcmPublicationStatus")).to_contain_text("verify before retrying")
    assert_retained_events(page, data)
    assert len(posts) == len(successful_extraction) == len(activity_upstream.queries) == 1
    assert activity_upstream.requested_paths == [PATH]
    assert activity_upstream.downloads == ["/0"]
    rows, _columns, path, table = successful_extraction[0]
    assert rows == data["events_data"]
    assert table == "Subscription_Events"
    assert Path(path).parent == offline.output
    assert published == [(
        "https://tableau.invalid", "site", "auth", "Synthetic project",
        "Synthetic prefix - Subscription Events", path, "3.19",
    )]
    assert data["published_datasources"] == []


def test_rejected_acknowledgement_clears_stale_results_and_shows_real_400(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
    activity_upstream: ActivityUpstream,
) -> None:
    """Show backend acknowledgement rejection without stale results or downloads."""
    page, _ = offline_page
    activity_upstream.pages = [http_response({"files": [{"path": PATH, "size": 0}]})]
    open_form(page, live_server)
    submit(page, live_server)
    expect(page.get_by_role("button", name="📥 Download CSV", exact=True)).to_be_visible()
    enable_publishing_with_target(page)
    page.evaluate("""() => {
        const fetch = window.fetch;
        window.fetch = (url, options) => {
            if (url === '/tcm-activity-logs') {
                const data = JSON.parse(options.body);
                delete data.acknowledge_replacement;
                options = {...options, body: JSON.stringify(data)};
            }
            return fetch(url, options);
        };
    }""")
    page.once("dialog", lambda dialog: dialog.accept())
    with page.expect_response(f"{live_server}/tcm-activity-logs") as pending:
        page.get_by_role("button", name="📋 Fetch Activity Logs", exact=True).click()
    assert pending.value.status == 400
    data = pending.value.json()
    assert data["success"] is False
    expect(page.locator("#copyResults")).to_contain_text(data["error"])
    expect(page.locator("#progress")).to_contain_text("TCM request validation failed")
    expect(page.locator("#progress")).not_to_contain_text("retrieval failed")
    expect(page.locator("#progress")).not_to_contain_text("successfully")
    expect(page.locator("#eventsTable")).to_have_count(0)
    expect(page.locator("#tcmPublicationStatus")).to_have_count(0)
    expect(page.get_by_role("button", name="📥 Download CSV", exact=True)).to_have_count(0)
    assert page.evaluate("window.tcmEventsData || []") == []
    assert len(activity_upstream.queries) == 1
    assert activity_upstream.downloads == ["/0"]
    assert offline.violations == []


def test_date_validation_failure_shows_validation_heading(
    offline_page: tuple[Page, list[str]], live_server: str, offline: OfflineSafety,
) -> None:
    """Exercise the real date rejection without browser required-field validation."""
    page, _ = offline_page
    open_form(page, live_server)
    page.locator("#tcm_start_date").fill("")
    page.locator("#tcmLogsForm").evaluate("form => form.noValidate = true")
    with page.expect_response(f"{live_server}/tcm-activity-logs") as pending:
        page.locator('#tcmLogsForm button[type="submit"]').click()
    assert pending.value.status == 400
    expect(page.locator("#progress")).to_contain_text("TCM request validation failed")
    expect(page.locator("#copyResults")).to_contain_text(
        "Custom date range requires both start and end dates",
    )
    expect(page.locator("#eventsTable")).to_have_count(0)
    assert list(offline.output.iterdir()) == []


def test_invalid_date_error_renders_submitted_markup_as_text(
    offline_page: tuple[Page, list[str]], live_server: str,
) -> None:
    """Real validation errors must not interpret submitted date text as HTML."""
    page, _ = offline_page
    open_form(page, live_server)
    page.locator("#tcm_start_date").evaluate("input => input.type = 'text'")
    payload = '<svg onload="window.errorMarkupExecuted = true"></svg>'
    page.locator("#tcm_start_date").fill(payload)
    with page.expect_response(f"{live_server}/tcm-activity-logs") as pending:
        page.locator('#tcmLogsForm button[type="submit"]').click()
    assert pending.value.status == 400
    expect(page.locator("#copyResults")).to_contain_text(payload)
    expect(page.locator("#copyResults svg")).to_have_count(0)
    assert page.evaluate("window.errorMarkupExecuted === true") is False
    page.evaluate("""payload => showError(payload, payload, {
        error_type: payload, traceback: payload, response: payload,
    })""", payload)
    expect(page.locator("#copyResults")).to_contain_text(payload)
    expect(page.locator("#progress")).to_have_text(payload)
    expect(page.locator("#copyResults svg, #progress svg")).to_have_count(0)
    assert page.evaluate("window.errorMarkupExecuted === true") is False


@pytest.mark.parametrize("failure", ["pagination", "download"])
def test_partial_retrieval_warns_and_downloads_recovered_rows(
    offline_page: tuple[Page, list[str]], live_server: str,
    activity_upstream: ActivityUpstream, failure: str,
) -> None:
    """Real partial responses retain the nine-column table and browser download."""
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
    page.once("dialog", lambda dialog: dialog.accept())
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
                "Synthetic metric", "actor", ""]
    assert page.locator("#eventsTable tbody tr td").all_text_contents() == expected
    with page.expect_download() as pending:
        page.get_by_role("button", name="📥 Download CSV", exact=True).click()
    download = pending.value
    assert download.failure() is None
    with Path(download.path()).open(newline="") as exported:
        rows = list(csv.reader(exported, delimiter="\t"))
    assert rows == [["Event Time", "Event Type", "Subscription Operation", "Subscriber User ID",
                     "Subscriber User Name or email", "Metric ID", "Metric Name",
                     "Initiating User ID", "Initiating User Name"], expected]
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
    expected = ["", EVENT_TYPE, marker, "", "", "", "", "", ""]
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
