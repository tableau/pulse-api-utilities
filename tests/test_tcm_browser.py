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
