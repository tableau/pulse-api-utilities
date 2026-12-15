from __future__ import annotations

import json
from typing import Any

import pytest

from conftest import OfflineSafety

pytestmark = pytest.mark.backend

EVENT_TYPE = "metric_subscription_change"
PATH = "/synthetic/subscriptions.json"


def test_empty_file_has_no_events_or_warnings(offline: OfflineSafety) -> None:
    assert offline.app.parse_tcm_subscription_file("\r\n \t\n", PATH, EVENT_TYPE) == ([], [])


@pytest.mark.parametrize("field_name", [
    "eventType", "eventId", "eventTime", "timestamp", "createdAt", "time",
    "actorUserLuid", "scopedMetricId", "subscriptionOperation", "subscriberUserLuid",
    "targetUserLuid", "metricName", "definitionName", "definitionId", "action",
    "dataSourceId", "subpage", "embeddingWebComponent",
])
@pytest.mark.parametrize("value", [{}, ["private-marker"]], ids=["object", "list"])
def test_structured_scalar_fields_are_rejected(
    offline: OfflineSafety, field_name: str, value: Any,
) -> None:
    event = {"eventType": EVENT_TYPE, field_name: value}
    assert offline.app.parse_tcm_subscription_file(json.dumps(event), PATH, EVENT_TYPE) == (
        [], [f"{PATH}, line 1: invalid scalar field {field_name}"],
    )


@pytest.mark.parametrize("content, diagnostic", [
    ('{"private-marker":', "invalid JSON"),
    ("{}\r{}", "invalid JSON"),
    ("null", "expected JSON object"),
    ("[]", "expected JSON object"),
    ("42", "expected JSON object"),
    ("false", "expected JSON object"),
    ('"private-marker"', "expected JSON object"),
    ("{}", "missing or conflicting eventType"),
    ('{"eventType": null}', "missing or conflicting eventType"),
    ('{"eventType": false}', "missing or conflicting eventType"),
    ('{"eventType": 0}', "missing or conflicting eventType"),
    ('{"eventType": "access_pulse_homepage"}', "missing or conflicting eventType"),
])
def test_invalid_records_have_exact_value_free_diagnostics(
    offline: OfflineSafety, content: str, diagnostic: str,
) -> None:
    assert offline.app.parse_tcm_subscription_file(content, PATH, EVENT_TYPE) == (
        [], [f"{PATH}, line 1: {diagnostic}"],
    )


@pytest.mark.parametrize("event_type", [EVENT_TYPE, "access_pulse_homepage", None])
def test_multiple_diagnostics_use_schema_order_before_event_type_equality(
    offline: OfflineSafety, event_type: str | None,
) -> None:
    event = {"embeddingWebComponent": ["private-marker"], "actorUserLuid": {},
             "eventId": {}, "eventType": event_type}
    assert offline.app.parse_tcm_subscription_file(json.dumps(event), PATH, EVENT_TYPE) == (
        [], [f"{PATH}, line 1: invalid scalar field eventId",
             f"{PATH}, line 1: invalid scalar field actorUserLuid",
             f"{PATH}, line 1: invalid scalar field embeddingWebComponent"],
    )


@pytest.mark.parametrize("null_fields", [False, True], ids=["missing", "null"])
def test_all_eighteen_fields_are_normalized_to_explicit_empty_strings(
    offline: OfflineSafety, null_fields: bool,
) -> None:
    expected = {
        "eventType": EVENT_TYPE, "eventId": "", "eventTime": "", "timestamp": "",
        "createdAt": "", "time": "", "actorUserLuid": "", "scopedMetricId": "",
        "subscriptionOperation": "", "subscriberUserLuid": "", "targetUserLuid": "",
        "metricName": "", "definitionName": "", "definitionId": "", "action": "",
        "dataSourceId": "", "subpage": "", "embeddingWebComponent": "",
    }
    event = ({name: None for name in expected} if null_fields else {})
    event["eventType"] = EVENT_TYPE
    assert offline.app.parse_tcm_subscription_file(json.dumps(event), PATH, EVENT_TYPE) == (
        [expected], [],
    )


def test_scalar_normalization_preserves_strings_false_zero_and_unknown_properties(
    offline: OfflineSafety,
) -> None:
    event = {
        "eventType": EVENT_TYPE, "eventId": False, "eventTime": 0, "timestamp": 1.25,
        "createdAt": "  unchanged\t", "time": None, "actorUserLuid": True,
        "scopedMetricId": 42, "subscriptionOperation": "false", "subscriberUserLuid": 0,
        "targetUserLuid": False, "metricName": "M\u00e9tric", "definitionName": "",
        "definitionId": -2, "action": "0", "dataSourceId": None, "subpage": True,
        "embeddingWebComponent": 3.5, "initiatingUserLuid": {"nested": [None, False, 0]},
        "unknown": [{"more": [1, "two"]}], "unknownNull": None, "unknownFalse": False,
    }
    expected = {
        "eventType": EVENT_TYPE, "eventId": "false", "eventTime": "0", "timestamp": "1.25",
        "createdAt": "  unchanged\t", "time": "", "actorUserLuid": "true",
        "scopedMetricId": "42", "subscriptionOperation": "false", "subscriberUserLuid": "0",
        "targetUserLuid": "false", "metricName": "M\u00e9tric", "definitionName": "",
        "definitionId": "-2", "action": "0", "dataSourceId": "", "subpage": "true",
        "embeddingWebComponent": "3.5", "initiatingUserLuid": {"nested": [None, False, 0]},
        "unknown": [{"more": [1, "two"]}], "unknownNull": None, "unknownFalse": False,
    }
    assert offline.app.parse_tcm_subscription_file(json.dumps(event), PATH, EVENT_TYPE) == (
        [expected], [],
    )


def test_valid_siblings_and_duplicates_keep_source_order_and_physical_line_numbers(
    offline: OfflineSafety,
) -> None:
    first = json.dumps({"eventType": EVENT_TYPE, "eventId": "z"})
    second = json.dumps({"eventType": EVENT_TYPE, "eventId": "a"})
    content = "\r\n \t\r\n" + first + "\r\nnull\r\n\t\r\n" + second + "\n{\n" + first + "\n"
    events, warnings = offline.app.parse_tcm_subscription_file(content, PATH, EVENT_TYPE)
    assert [event["eventId"] for event in events] == ["z", "a", "z"]
    assert events[0] == events[2]
    assert warnings == [f"{PATH}, line 4: expected JSON object", f"{PATH}, line 7: invalid JSON"]
