from __future__ import annotations

import csv
from io import StringIO
import json
from pathlib import Path
from typing import Any, cast
from urllib.parse import parse_qs, urlsplit
import xml.etree.ElementTree as ET

import pytest
import requests

from conftest import OfflineSafety
from tcm_test_support import http_response

pytestmark = pytest.mark.backend

HEADERS: list[str] = [
    "Event Time", "Event Type", "Subscription Operation", "Subscriber User ID",
    "Subscriber User Name or email", "Metric ID", "Metric Name",
    "Initiating User ID", "Initiating User Name",
    "Action", "Definition ID", "Definition Name", "Datasource ID",
    "Subpage", "Embedding Web Component",
]
EVENT_FIELDS: list[str] = [
    "event_time", "event_type", "subscription_operation", "subscriber_user_id",
    "subscriber_user_name", "metric_id", "metric_name", "initiating_user_id",
    "initiating_user_name",
    "action", "definition_id", "definition_name", "datasource_id",
    "subpage", "embedding_web_component",
]
PAYLOAD: dict[str, str] = {
    "tcm_uri": "https://tcm.invalid", "pat_token": "synthetic-tcm-pat",
    "site_luid": "log-site", "tableau_server": "https://tableau.invalid",
    "tableau_site_id": "synthetic-site", "tableau_pat_name": "synthetic-pat-name",
    "tableau_pat_token": "synthetic-tableau-pat", "date_range_type": "custom",
    "start_date": "2026-01-02", "end_date": "2026-01-02",
}


@pytest.fixture
def upstream(offline: OfflineSafety) -> list[requests.PreparedRequest]:
    """Install synthetic upstream contracts and return their request ledger."""
    ledger: list[requests.PreparedRequest] = []
    log_path = "/synthetic/eventType=metric_subscription_change/part-1.json"
    events: list[dict[str, str]] = [
        {"eventTime": "2026-01-02T01:00:00Z", "eventType": "metric_subscription_change",
         "actorUserLuid": "actor", "initiatingUserLuid": "source-initiator",
         "scopedMetricId": "direct", "subscriptionOperation": "subscribe",
         "subscriberUserLuid": "subscriber", "targetUserLuid": "target"},
        {"eventTime": "2026-01-02T02:00:00Z", "eventType": "metric_subscription_change",
         "actorUserLuid": "actor", "initiatingUserLuid": "source-initiator",
         "scopedMetricId": "scoped", "subscriptionOperation": "unsubscribe",
         "targetUserLuid": "target"},
        {"eventTime": "2026-01-02T03:00:00Z", "eventType": "metric_subscription_change",
         "actorUserLuid": "actor", "initiatingUserLuid": "source-initiator",
         "scopedMetricId": "direct", "subscriptionOperation": "subscribe"},
    ]

    # Synthetic JSON bodies contain nested dictionaries, lists and scalar values.
    def response(
        body: dict[str, Any] | str, content_type: str = "application/json",
    ) -> requests.Response:
        """Build a successful in-memory response with JSON or text content."""
        result = requests.Response()
        result.status_code = 200
        result.encoding = "utf-8"
        result.headers["Content-Type"] = content_type
        result._content = (
            json.dumps(body) if content_type == "application/json" else cast(str, body)
        ).encode()
        return result

    def dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        """Record requests and serve matching TCM, download, or Tableau contracts."""
        url = urlsplit(cast(str, request.url))
        query: dict[str, list[str]] = parse_qs(url.query)
        key: tuple[str | None, str, str, str] = (request.method, url.scheme, url.netloc, url.path)
        ledger.append(request)
        if key == ("POST", "https", "tcm.invalid", "/api/v1/pat/login") and not query:
            assert json.loads(cast(str | bytes, request.body)) == {"token": "synthetic-tcm-pat"}
            return response({"sessionToken": "synthetic-session", "tenantId": "tenant"})
        if (url.scheme == "https" and url.netloc == "tcm.invalid"
                and url.path == "/api/v1/tenants/tenant/sites/log-site/activitylog"):
            assert request.headers["x-tableau-session-token"] == "synthetic-session"
            if request.method == "GET" and query == {
                "startTime": ["2026-01-02T00:00:00"], "endTime": ["2026-01-02T23:59:59"],
                "eventType": ["metric_subscription_change"],
            }:
                return response({"files": [{"path": log_path, "size": 0}]})
            if request.method == "POST" and not query:
                assert json.loads(cast(str | bytes, request.body)) == {
                    "tenantId": "tenant", "files": [log_path],
                }
                return response({"files": [
                    {"path": log_path, "url": "https://download.invalid/log.ndjson"},
                ]})
        if key == ("GET", "https", "download.invalid", "/log.ndjson") and not query:
            assert "x-tableau-session-token" not in request.headers
            assert "X-Tableau-Auth" not in request.headers
            return response("\n".join(json.dumps(event) for event in events), "application/x-ndjson")
        if key == ("POST", "https", "tableau.invalid", "/api/3.19/auth/signin") and not query:
            credentials = cast(
                ET.Element, ET.fromstring(cast(str | bytes, request.body)).find("credentials"),
            )
            assert credentials.attrib == {"personalAccessTokenName": "synthetic-pat-name",
                                          "personalAccessTokenSecret": "synthetic-tableau-pat"}
            assert cast(ET.Element, credentials.find("site")).attrib == {"contentUrl": "synthetic-site"}
            return response(
                '<tsResponse xmlns="http://tableau.com/api"><credentials token="synthetic-auth">'
                '<site id="tableau-site"/><user id="actor"/></credentials></tsResponse>',
                "application/xml",
            )
        if request.method == "GET" and url.scheme == "https" and url.netloc == "tableau.invalid":
            assert request.headers["X-Tableau-Auth"] == "synthetic-auth"
            if url.path == "/api/3.19/sites/tableau-site/users" and query == {
                "pageSize": ["1000"], "pageNumber": ["1"],
            }:
                return response('<tsResponse xmlns="http://tableau.com/api"><pagination totalAvailable="4"/>'
                                '<users><user id="actor" name="actor@example.invalid"/>'
                                '<user id="subscriber" name="subscriber@example.invalid"/>'
                                '<user id="target" name="target@example.invalid"/>'
                                '<user id="source-initiator" name="not-the-actor@example.invalid"/>'
                                '</users></tsResponse>', "application/xml")
            if url.path == "/api/-/pulse/definitions" and query == {"page_size": ["1000"]}:
                return response({"definitions": [
                    {"metadata": {"id": "definition", "name": "Definition revenue"}},
                ]})
            if url.path == "/api/-/pulse/metrics/direct" and not query:
                return response({"metric": {"metadata": {"name": "Direct revenue"}}})
            if url.path == "/api/-/pulse/metrics/scoped" and not query:
                return response({"metric": {
                    "definition_id": "definition",
                    "specification": {"filters": [{"field": "Region", "value": "West"}]},
                }})
        return None

    # Assertions inside app-caught request code must also fail at fixture teardown.
    def checked_dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        """Keep contract failures visible even when app request handling catches them."""
        try:
            return dispatch(request)
        except Exception as error:
            offline.violations.append(f"Synthetic upstream contract: {error}")
            raise

    offline.dispatch = checked_dispatch
    return ledger


def test_subscription_route_results_and_real_tsv(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
) -> None:
    """Verify enriched subscription results and real exports without Hyper or publication."""
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=PAYLOAD)
    assert response.status_code == 200
    data: dict[str, Any] = response.get_json()
    assert data["success"] is True
    assert (data["log_count"], data["failed_count"], data["events_analyzed"],
            data["unique_users"], data["unique_metrics"]) == (1, 0, 3, 3, 2)
    expected_rows: list[list[str]] = [
        ["2026-01-02T01:00:00Z", "metric_subscription_change", "subscribe", "subscriber",
         "subscriber@example.invalid", "direct", "Direct revenue", "actor", "actor@example.invalid",
         "", "", "", "", "", ""],
        ["2026-01-02T02:00:00Z", "metric_subscription_change", "unsubscribe", "target",
         "target@example.invalid", "scoped", "Definition revenue (Scoped)", "actor",
         "actor@example.invalid", "", "", "", "", "", ""],
        ["2026-01-02T03:00:00Z", "metric_subscription_change", "subscribe", "actor",
         "actor@example.invalid", "direct", "Direct revenue", "actor", "actor@example.invalid",
         "", "", "", "", "", ""],
    ]
    assert data["events_data"] == [dict(zip(EVENT_FIELDS, row)) for row in expected_rows]
    assert Path(data["csv_file"]).name == data["csv_file"]
    assert data["csv_file"].startswith(
        "tcm_subscription_events_2026_to_01_to_02_to_2026_to_01_to_02_log-site_",
    )
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as export:
        assert list(csv.reader(export, delimiter="\t")) == [HEADERS, *reversed(expected_rows)]
    raw = (offline.output / data["output_file"]).read_text()
    assert "TABLEAU CLOUD MANAGER - METRIC SUBSCRIPTION CHANGE LOGS" in raw
    assert '"initiatingUserLuid": "source-initiator"' in raw
    assert sorted(path.suffix for path in offline.output.iterdir()) == [".csv", ".txt"]
    assert data["hyper_file"] is None
    assert data["published_datasources"] == []
    assert len(upstream) == 9


def test_subscription_route_preserves_rows_when_name_lookups_fail(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
) -> None:
    """Keep IDs and real TSV values intact when upstream name lookups return 503."""
    dispatch = offline.dispatch
    assert dispatch is not None
    lookup_urls = {
        "https://tableau.invalid/api/3.19/sites/tableau-site/users?pageSize=1000&pageNumber=1",
        "https://tableau.invalid/api/-/pulse/metrics/direct",
        "https://tableau.invalid/api/-/pulse/metrics/scoped",
    }
    failed_lookups: set[str] = set()

    def failing_dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        """Reuse the checked contracts, replacing only exact lookup GET responses."""
        result = dispatch(request)
        if request.method == "GET" and request.url in lookup_urls:
            if result is None:
                offline.deny(f"Missing synthetic lookup contract: {request.url}")
            failed_lookups.add(cast(str, request.url))
            result = requests.Response()
            result.status_code = 503
            result.encoding = "utf-8"
            result.headers["Content-Type"] = "text/plain"
            result._content = b"Synthetic name lookup unavailable"
        return result

    offline.dispatch = failing_dispatch
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=PAYLOAD)
    assert response.status_code == 200
    data: dict[str, Any] = response.get_json()
    assert data["success"] is True
    assert (data["log_count"], data["failed_count"], data["events_analyzed"],
            data["unique_users"], data["unique_metrics"]) == (1, 0, 3, 3, 2)
    expected_rows: list[list[str]] = [
        ["2026-01-02T01:00:00Z", "metric_subscription_change", "subscribe", "subscriber",
         "", "direct", "", "actor", "", "", "", "", "", "", ""],
        ["2026-01-02T02:00:00Z", "metric_subscription_change", "unsubscribe", "target",
         "", "scoped", "", "actor", "", "", "", "", "", "", ""],
        ["2026-01-02T03:00:00Z", "metric_subscription_change", "subscribe", "actor",
         "", "direct", "", "actor", "", "", "", "", "", "", ""],
    ]
    assert data["events_data"] == [dict(zip(EVENT_FIELDS, row)) for row in expected_rows]
    assert {
        "https://tableau.invalid/api/3.19/sites/tableau-site/users?pageSize=1000&pageNumber=1",
        "https://tableau.invalid/api/-/pulse/metrics/direct",
        "https://tableau.invalid/api/-/pulse/metrics/scoped",
    } == failed_lookups
    assert failed_lookups <= {request.url for request in upstream}
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as export:
        assert list(csv.reader(export, delimiter="\t")) == [
            HEADERS, expected_rows[2], expected_rows[1], expected_rows[0],
        ]
    assert sorted(path.suffix for path in offline.output.iterdir()) == [".csv", ".txt"]
    assert data["hyper_file"] is None
    assert data["published_datasources"] == []


@pytest.mark.parametrize("missing", ["tcm_uri", "pat_token", "site_luid", "tableau_server",
                                     "tableau_site_id", "tableau_pat_name", "tableau_pat_token"])
def test_all_seven_credentials_required_before_remote_work(offline: OfflineSafety, missing: str) -> None:
    """Verify omitting any required credential produces the validation error."""
    payload: dict[str, str] = {**PAYLOAD, missing: ""}
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=payload)
    data: dict[str, Any] = response.get_json()
    assert data["success"] is False
    assert data["error"] == "Missing required fields: all TCM and Tableau credentials are required"


def test_extraction_schema_and_rows_without_native_execution(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Hyper extraction inputs and response metadata using a capture stub."""
    captured: list[tuple[list[dict[str, str]], list[tuple[str, str, str]], str, str]] = []

    def extraction(
        rows: list[dict[str, str]], columns: list[tuple[str, str, str]], path: str, table: str,
    ) -> dict[str, bool | int]:
        """Capture extraction inputs and check output placement without running Hyper."""
        captured.append((rows, columns, path, table))
        return {"success": True, "row_count": len(rows)}

    for name in ("SqlType", "TableDefinition", "TableName", "Connection", "Inserter", "Telemetry"):
        monkeypatch.delattr(offline.app, name, raising=False)
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=PAYLOAD)
    data: dict[str, Any] = response.get_json()
    assert data["success"] is True
    assert len(captured) == 1
    rows, columns, path, table = captured[0]
    assert rows == data["events_data"]
    assert table == "Subscription_Events"
    assert columns == [
        ("Event Time", "text", "event_time"),
        ("Event Type", "text", "event_type"),
        ("Subscription Operation", "text", "subscription_operation"),
        ("Subscriber User ID", "text", "subscriber_user_id"),
        ("Subscriber User Name", "text", "subscriber_user_name"),
        ("Metric ID", "text", "metric_id"),
        ("Metric Name", "text", "metric_name"),
        ("Initiating User ID", "text", "initiating_user_id"),
        ("Initiating User Name", "text", "initiating_user_name"),
        ("Action", "text", "action"),
        ("Definition ID", "text", "definition_id"),
        ("Definition Name", "text", "definition_name"),
        ("Datasource ID", "text", "datasource_id"),
        ("Subpage", "text", "subpage"),
        ("Embedding Web Component", "text", "embedding_web_component"),
    ]
    assert Path(path).parent == offline.output
    assert data["hyper_file"] == Path(path).name
    assert data["published_datasources"] == []


@pytest.mark.parametrize("lookup_fails", [False, True], ids=["lookup-ok", "lookup-failed"])
@pytest.mark.parametrize("metric_name, definition_name", [
    ('Historical\tmetric\n"one"', 'Historical\tdefinition\n"one"'),
    ("Unknown", "Unknown"),
], ids=["special-characters", "literal-unknown"])
def test_source_names_stay_per_row_across_route_tsv_and_extraction(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    successful_extraction: list[tuple[Any, ...]], lookup_fails: bool,
    metric_name: str, definition_name: str,
) -> None:
    """Historical source names survive shared metric IDs, lookup failures, and TSV quoting."""
    dispatch = offline.dispatch
    assert dispatch is not None
    events = [
        {"eventType": "metric_subscription_change", "eventTime": "2026-01-02T01:00:00Z",
         "actorUserLuid": "actor", "initiatingUserLuid": "source-initiator",
         "subscriberUserLuid": "subscriber", "scopedMetricId": "scoped",
         "subscriptionOperation": "subscribe", "eventId": "event-1", "action": "add",
         "metricName": metric_name, "definitionId": "definition",
         "definitionName": definition_name, "dataSourceId": "datasource-1",
         "subpage": "overview", "embeddingWebComponent": "tableau-pulse"},
        {"eventType": "metric_subscription_change", "eventTime": "2026-01-02T02:00:00Z",
         "actorUserLuid": "actor", "targetUserLuid": "target", "scopedMetricId": "scoped",
         "subscriptionOperation": "unsubscribe", "eventId": "event-2", "action": "remove",
         "metricName": "Historical metric two", "definitionId": "definition",
         "definitionName": "Historical definition two"},
        {"eventType": "metric_subscription_change", "eventTime": "2026-01-02T03:00:00Z",
         "actorUserLuid": "actor", "scopedMetricId": "scoped", "definitionId": "definition"},
        {"eventType": "metric_subscription_change", "eventTime": "2026-01-02T04:00:00Z",
         "definitionId": "definition"},
    ]

    def source_dispatch(request: requests.PreparedRequest) -> requests.Response | None:
        if request.url == "https://download.invalid/log.ndjson":
            return http_response("\n".join(json.dumps(event) for event in events), raw=True)
        if lookup_fails and request.url == "https://tableau.invalid/api/-/pulse/metrics/scoped":
            return http_response("unavailable", 503)
        return dispatch(request)

    offline.dispatch = source_dispatch
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=PAYLOAD)
    assert response.status_code == 200
    data = response.get_json()
    assert data["success"] is True
    assert data["retrieval_complete"] is True
    expected_rows = [
        ["2026-01-02T01:00:00Z", "metric_subscription_change", "subscribe", "subscriber",
         "subscriber@example.invalid", "scoped", metric_name, "actor",
         "actor@example.invalid", "add", "definition",
         definition_name, "datasource-1", "overview", "tableau-pulse"],
        ["2026-01-02T02:00:00Z", "metric_subscription_change", "unsubscribe", "target",
         "target@example.invalid", "scoped", "Historical metric two", "actor",
         "actor@example.invalid", "remove", "definition",
         "Historical definition two", "", "", ""],
        ["2026-01-02T03:00:00Z", "metric_subscription_change", "", "actor",
         "actor@example.invalid", "scoped", "" if lookup_fails else "Definition revenue (Scoped)",
         "actor", "actor@example.invalid", "", "definition", "Definition revenue", "", "", ""],
        ["2026-01-02T04:00:00Z", "metric_subscription_change", "", "", "", "", "", "", "",
         "", "definition", "Definition revenue", "", "", ""],
    ]
    expected = [dict(zip(EVENT_FIELDS, row)) for row in expected_rows]
    assert all("event_id" not in row and "eventId" not in row for row in data["events_data"])
    assert data["events_data"] == expected
    assert len(successful_extraction) == 1
    assert successful_extraction[0][0] == expected
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as export:
        assert list(csv.reader(export, delimiter="\t")) == [HEADERS, *reversed(expected_rows)]
    assert data["published_datasources"] == []
    raw = (offline.output / data["output_file"]).read_text()
    assert '"eventId": "event-1"' in raw
    assert '"eventId": "event-2"' in raw
    assert sum("/pulse/definitions?" in cast(str, request.url) for request in upstream) == 1


@pytest.mark.parametrize("name_location", ["name", "metadata"])
def test_unknown_metric_details_fall_back_to_available_definition(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    successful_extraction: list[tuple[Any, ...]], name_location: str,
) -> None:
    """A placeholder direct name must not suppress a real definition fallback."""
    dispatch = offline.dispatch
    assert dispatch is not None
    events = [
        {"eventType": "metric_subscription_change", "scopedMetricId": "scoped",
         "definitionId": "definition"},
        {"eventType": "metric_subscription_change", "scopedMetricId": "scoped"},
    ]

    def placeholder_details(request: requests.PreparedRequest) -> requests.Response | None:
        if request.url == "https://download.invalid/log.ndjson":
            return http_response("\n".join(json.dumps(event) for event in events), raw=True)
        if request.url == "https://tableau.invalid/api/-/pulse/metrics/scoped":
            metric = {"definition_id": "definition",
                      "specification": {"filters": [{"field": "Region", "value": "West"}]}}
            metric.update({"name": "Unknown"} if name_location == "name"
                          else {"metadata": {"name": "Unknown"}})
            return http_response({"metric": metric})
        return dispatch(request)

    offline.dispatch = placeholder_details
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=PAYLOAD)
    assert response.status_code == 200
    data = response.get_json()
    assert data["success"] is data["retrieval_complete"] is True
    expected_rows = [
        ["", "metric_subscription_change", "", "", "", "scoped", "Definition revenue (Scoped)",
         "", "", "", "definition", "Definition revenue", "", "", ""],
        ["", "metric_subscription_change", "", "", "", "scoped", "Definition revenue (Scoped)",
         "", "", "", "", "", "", "", ""],
    ]
    expected = [dict(zip(EVENT_FIELDS, row)) for row in expected_rows]
    assert data["events_data"] == expected
    assert successful_extraction[0][0] == expected
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as export:
        assert list(csv.reader(export, delimiter="\t")) == [HEADERS, *expected_rows]


@pytest.mark.parametrize("lookup_name", [None, "Unknown"], ids=["null", "unknown"])
def test_unavailable_lookup_names_are_blank_without_inferred_associations(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    successful_extraction: list[tuple[Any, ...]], lookup_name: str | None,
) -> None:
    """Lookup placeholders are not names, and metric details cannot invent source IDs."""
    dispatch = offline.dispatch
    assert dispatch is not None
    events = [
        {"eventType": "metric_subscription_change", "scopedMetricId": "scoped",
         "definitionId": "definition"},
        {"eventType": "metric_subscription_change", "scopedMetricId": "scoped"},
    ]

    def unavailable_names(request: requests.PreparedRequest) -> requests.Response | None:
        if request.url == "https://download.invalid/log.ndjson":
            return http_response("\n".join(json.dumps(event) for event in events), raw=True)
        if request.url == "https://tableau.invalid/api/-/pulse/definitions?page_size=1000":
            return http_response({"definitions": [
                {"metadata": {"id": "definition", "name": lookup_name}},
            ]})
        return dispatch(request)

    offline.dispatch = unavailable_names
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=PAYLOAD)
    assert response.status_code == 200
    data = response.get_json()
    assert data["success"] is True
    assert data["retrieval_complete"] is True
    expected_rows = [
        ["", "metric_subscription_change", "", "", "", "scoped", "", "", "",
         "", "definition", "", "", "", ""],
        ["", "metric_subscription_change", "", "", "", "scoped", "", "", "",
         "", "", "", "", "", ""],
    ]
    expected = [dict(zip(EVENT_FIELDS, row)) for row in expected_rows]
    assert data["events_data"] == expected
    assert len(successful_extraction) == 1
    assert successful_extraction[0][0] == expected
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as export:
        assert list(csv.reader(export, delimiter="\t")) == [HEADERS, *expected_rows]
    assert data["published_datasources"] == []


def test_report_files_default_to_application_directory(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify all three default report paths without writing beside application code."""
    destination = Path(offline.app.__file__).parent
    monkeypatch.delitem(offline.app.app.config, "TCM_EXPORT_DIRECTORY", raising=False)
    writes: list[Path] = []
    extracts: list[Path] = []

    def capture_open(path: str, *args: Any, **kwargs: Any) -> StringIO:
        """Keep default-path coverage entirely in memory."""
        writes.append(Path(path))
        return StringIO()

    def extraction(*args: Any) -> dict[str, bool | int]:
        """Record the third output without launching Hyper."""
        extracts.append(Path(args[2]))
        return {"success": True, "row_count": len(args[0])}

    monkeypatch.setattr(offline.app, "open", capture_open)
    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    response = offline.app.app.test_client().post("/tcm-activity-logs", json=PAYLOAD)
    data = response.get_json()
    assert response.status_code == 200
    assert data["success"] is True
    assert writes == [destination / data["csv_file"], destination / data["output_file"]]
    assert extracts == [destination / data["hyper_file"]]


@pytest.fixture
def successful_extraction(
    offline: OfflineSafety, monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[Any, ...]]:
    """Capture successful extraction inputs without creating a fake Hyper file."""
    extracted: list[tuple[Any, ...]] = []

    def extraction(*args: Any) -> dict[str, Any]:
        """Record extraction arguments and report the input row count."""
        extracted.append(args)
        return {"success": True, "row_count": len(args[0])}

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    return extracted


def assert_retained_exports(offline: OfflineSafety, data: dict[str, Any]) -> None:
    """Check the successful response, row counts, and real TSV/raw exports."""
    assert data["success"] is True
    assert data["summary"] == "Downloaded 1 logs, analyzed 3 events"
    assert len(data["events_data"]) == data["events_analyzed"] == 3
    assert all(set(row) == set(EVENT_FIELDS) for row in data["events_data"])
    with (offline.output / data["csv_file"]).open(newline="", encoding="utf-8") as export:
        assert list(csv.reader(export, delimiter="\t")) == [
            HEADERS,
            *[[row[field] for field in EVENT_FIELDS] for row in reversed(data["events_data"])],
        ]
    raw = (offline.output / data["output_file"]).read_text()
    assert "TABLEAU CLOUD MANAGER - METRIC SUBSCRIPTION CHANGE LOGS" in raw
    assert '"subscriberUserLuid": "subscriber"' in raw
    assert sorted(path.suffix for path in offline.output.iterdir()) == [".csv", ".txt"]


@pytest.mark.parametrize("target, project, prefix", [
    ({}, "Default", "TCM Activity"),
    ({"project_name": "  Synthetic Project  ", "datasource_prefix": "  Synthetic Prefix  "},
     "Synthetic Project", "Synthetic Prefix"),
], ids=["default-target", "explicit-target"])
def test_publication_success_uses_target(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    monkeypatch: pytest.MonkeyPatch, successful_extraction: list[tuple[Any, ...]],
    target: dict[str, str], project: str, prefix: str,
) -> None:
    """Publish captured rows to the default or trimmed explicit target."""
    published: list[tuple[Any, ...]] = []

    def publication(*args: Any) -> dict[str, Any]:
        """Capture publication arguments and return synthetic datasource metadata."""
        published.append(args)
        return {"success": True, "datasource_id": "synthetic-datasource",
                "web_url": "https://tableau.invalid/synthetic-datasource"}

    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, "publish_datasources": True, **target},
    )
    data: dict[str, Any] = response.get_json()
    assert response.status_code == 200
    assert_retained_exports(offline, data)
    assert len(successful_extraction) == 1
    rows, _columns, path, table = successful_extraction[0]
    assert rows == data["events_data"]
    assert Path(path).parent == offline.output
    assert table == "Subscription_Events"
    assert data["hyper_file"] == Path(path).name
    assert published == [(
        "https://tableau.invalid", "tableau-site", "synthetic-auth", project,
        f"{prefix} - Subscription Events", path, "3.19",
    )]
    assert data["published_datasources"] == [{
        "name": f"{prefix} - Subscription Events", "id": "synthetic-datasource",
        "url": "https://tableau.invalid/synthetic-datasource",
    }]
    assert {"success": True, "message": "     ✅ Published successfully"} in data["results"]


def test_publication_not_requested(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    successful_extraction: list[tuple[Any, ...]],
) -> None:
    """Retain extraction metadata and real exports without calling publication."""
    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, "publish_datasources": False},
    )
    data: dict[str, Any] = response.get_json()
    assert response.status_code == 200
    assert_retained_exports(offline, data)
    assert len(successful_extraction) == 1
    rows, _columns, path, table = successful_extraction[0]
    assert rows == data["events_data"]
    assert Path(path).parent == offline.output
    assert table == "Subscription_Events"
    assert data["hyper_file"] == Path(path).name
    assert data["published_datasources"] == []


def test_extraction_failure_prevents_publication(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep real exports when extraction fails, leaving publication denied."""
    extracted: list[tuple[Any, ...]] = []

    def extraction(*args: Any) -> dict[str, Any]:
        """Capture failed extraction inputs without writing a Hyper file."""
        extracted.append(args)
        return {"success": False, "error": "synthetic extraction failure"}

    monkeypatch.setattr(offline.app, "HYPER_AVAILABLE", True)
    monkeypatch.setattr(offline.app, "create_hyper_extract_from_data", extraction)
    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, "publish_datasources": True},
    )
    data: dict[str, Any] = response.get_json()
    assert response.status_code == 200
    assert_retained_exports(offline, data)
    assert len(extracted) == 1
    rows, _columns, path, table = extracted[0]
    assert rows == data["events_data"]
    assert Path(path).parent == offline.output
    assert table == "Subscription_Events"
    assert data["hyper_file"] is None
    assert data["published_datasources"] == []
    assert {"success": False, "message": "  ⚠️  Hyper extract failed: synthetic extraction failure"} in data["results"]


def test_publication_failure_retains_rows_and_files(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
    monkeypatch: pytest.MonkeyPatch, successful_extraction: list[tuple[Any, ...]],
) -> None:
    """Keep extracted rows, metadata, and real exports when publication fails."""
    published: list[tuple[Any, ...]] = []

    def publication(*args: Any) -> dict[str, Any]:
        """Capture publication arguments and return a synthetic failure."""
        published.append(args)
        return {"success": False, "error": "synthetic publication failure"}

    monkeypatch.setattr(offline.app, "publish_hyper_file", publication)
    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, "publish_datasources": True},
    )
    data: dict[str, Any] = response.get_json()
    assert response.status_code == 200
    assert_retained_exports(offline, data)
    assert len(successful_extraction) == 1
    rows, _columns, path, table = successful_extraction[0]
    assert rows == data["events_data"]
    assert Path(path).parent == offline.output
    assert table == "Subscription_Events"
    assert data["hyper_file"] == Path(path).name
    assert published == [(
        "https://tableau.invalid", "tableau-site", "synthetic-auth", "Default",
        "TCM Activity - Subscription Events", path, "3.19",
    )]
    assert data["published_datasources"] == []
    assert {"success": False, "message": "     ❌ Failed: synthetic publication failure"} in data["results"]


def test_unavailable_hyper_prevents_extraction_and_publication(
    offline: OfflineSafety, upstream: list[requests.PreparedRequest],
) -> None:
    """Keep both offline denial guards active when Hyper is unavailable."""
    response = offline.app.app.test_client().post(
        "/tcm-activity-logs", json={**PAYLOAD, "publish_datasources": True},
    )
    data: dict[str, Any] = response.get_json()
    assert response.status_code == 200
    assert_retained_exports(offline, data)
    assert data["hyper_file"] is None
    assert data["published_datasources"] == []
    assert {"success": False, "message": "\n⚠️  Cannot publish: tableauhyperapi not installed"} in data["results"]
    assert {"success": True, "message": "   Run: pip install tableauhyperapi"} in data["results"]
