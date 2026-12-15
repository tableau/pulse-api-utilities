from __future__ import annotations

from copy import deepcopy

import pytest

from conftest import OfflineSafety

pytestmark = pytest.mark.backend


def normalized_event(**fields: str) -> dict[str, str]:
    return {
        "eventType": "metric_subscription_change", "eventId": "", "eventTime": "",
        "timestamp": "", "createdAt": "", "time": "", "actorUserLuid": "",
        "scopedMetricId": "", "subscriptionOperation": "", "subscriberUserLuid": "",
        "targetUserLuid": "", "metricName": "", "definitionName": "", "definitionId": "",
        "action": "", "dataSourceId": "", "subpage": "", "embeddingWebComponent": "",
        **fields,
    }


def test_empty_input_has_no_rows_or_lookup_ids(offline: OfflineSafety) -> None:
    assert offline.app.build_tcm_subscription_rows([]) == ([], set(), set())


def test_full_event_uses_actor_and_subscriber_but_not_recorded_names(offline: OfflineSafety) -> None:
    event = normalized_event(
        eventId="event", eventTime="2026-01-02T01:00:00Z", timestamp="timestamp",
        createdAt="created", time="time", actorUserLuid="actor", scopedMetricId="metric",
        subscriptionOperation="subscribe", subscriberUserLuid="subscriber",
        targetUserLuid="target", initiatingUserLuid="ignored-initiator",
        metricName="Recorded metric", definitionName="Recorded definition", definitionId="definition",
        subscriberUserName="Recorded subscriber", initiatingUserName="Recorded initiator",
        actorUserName="Recorded actor", action="action", dataSourceId="datasource",
        subpage="subpage", embeddingWebComponent="component",
    )
    assert offline.app.build_tcm_subscription_rows([event]) == ([{
        "event_time": "2026-01-02T01:00:00Z",
        "event_type": "metric_subscription_change",
        "subscription_operation": "subscribe",
        "subscriber_user_id": "subscriber",
        "subscriber_user_name": "",
        "metric_id": "metric",
        "metric_name": "",
        "initiating_user_id": "actor",
        "initiating_user_name": "",
    }], {"actor", "subscriber"}, {"metric"})


@pytest.mark.parametrize("fields, subscriber, actor, users", [
    ({"actorUserLuid": "actor", "targetUserLuid": "target"},
     "target", "actor", {"actor", "target"}),
    ({"actorUserLuid": "actor"}, "actor", "actor", {"actor"}),
    ({"subscriberUserLuid": "subscriber", "targetUserLuid": "target"},
     "subscriber", "", {"subscriber"}),
    ({"targetUserLuid": "target"}, "target", "", {"target"}),
    ({"initiatingUserLuid": "ignored-initiator"}, "", "", set()),
], ids=["target-fallback", "actor-fallback", "subscriber-only", "target-only", "no-associations"])
def test_subscriber_fallbacks_and_lookup_ids(
    offline: OfflineSafety, fields: dict[str, str], subscriber: str, actor: str, users: set[str],
) -> None:
    assert offline.app.build_tcm_subscription_rows([normalized_event(**fields)]) == ([{
        "event_time": "",
        "event_type": "metric_subscription_change",
        "subscription_operation": "",
        "subscriber_user_id": subscriber,
        "subscriber_user_name": "",
        "metric_id": "",
        "metric_name": "",
        "initiating_user_id": actor,
        "initiating_user_name": "",
    }], users, set())


@pytest.mark.parametrize("fields, expected_time", [
    ({"eventTime": "event-time", "timestamp": "timestamp", "createdAt": "created", "time": "time"},
     "event-time"),
    ({"timestamp": "timestamp", "createdAt": "created", "time": "time"}, "timestamp"),
    ({"createdAt": "created", "time": "time"}, "created"),
    ({"time": "time"}, "time"),
    ({}, ""),
], ids=["event-time-first", "timestamp-first", "created-first", "time-only", "no-timestamp"])
def test_timestamp_precedence(
    offline: OfflineSafety, fields: dict[str, str], expected_time: str,
) -> None:
    assert offline.app.build_tcm_subscription_rows([normalized_event(**fields)]) == ([{
        "event_time": expected_time,
        "event_type": "metric_subscription_change",
        "subscription_operation": "",
        "subscriber_user_id": "",
        "subscriber_user_name": "",
        "metric_id": "",
        "metric_name": "",
        "initiating_user_id": "",
        "initiating_user_name": "",
    }], set(), set())


@pytest.mark.parametrize("value", ["0", "false"])
def test_normalized_zero_and_false_are_truthy_source_values(
    offline: OfflineSafety, value: str,
) -> None:
    event = normalized_event(
        eventTime=value, timestamp="unused-timestamp", actorUserLuid=value,
        subscriberUserLuid=value, targetUserLuid="unused-target", scopedMetricId=value,
        subscriptionOperation=value,
    )
    assert offline.app.build_tcm_subscription_rows([event]) == ([{
        "event_time": value,
        "event_type": "metric_subscription_change",
        "subscription_operation": value,
        "subscriber_user_id": value,
        "subscriber_user_name": "",
        "metric_id": value,
        "metric_name": "",
        "initiating_user_id": value,
        "initiating_user_name": "",
    }], {value}, {value})


def test_duplicate_rows_keep_source_order_with_deduplicated_ids_and_fresh_outputs(
    offline: OfflineSafety,
) -> None:
    first = normalized_event(eventTime="z-time", actorUserLuid="actor",
                             subscriberUserLuid="subscriber", scopedMetricId="metric")
    second = normalized_event(eventTime="a-time", actorUserLuid="subscriber",
                              targetUserLuid="actor", scopedMetricId="metric")
    events = [first, second, first]
    original = deepcopy(events)
    expected_first = {
        "event_time": "z-time",
        "event_type": "metric_subscription_change",
        "subscription_operation": "",
        "subscriber_user_id": "subscriber",
        "subscriber_user_name": "",
        "metric_id": "metric",
        "metric_name": "",
        "initiating_user_id": "actor",
        "initiating_user_name": "",
    }
    expected_second = {
        "event_time": "a-time",
        "event_type": "metric_subscription_change",
        "subscription_operation": "",
        "subscriber_user_id": "actor",
        "subscriber_user_name": "",
        "metric_id": "metric",
        "metric_name": "",
        "initiating_user_id": "subscriber",
        "initiating_user_name": "",
    }
    rows, users, metrics = offline.app.build_tcm_subscription_rows(events)
    assert (rows, users, metrics) == (
        [expected_first, expected_second, expected_first], {"actor", "subscriber"}, {"metric"},
    )
    assert events == original
    assert rows[0] is not rows[2]
    assert rows[0] is not first
    again, again_users, again_metrics = offline.app.build_tcm_subscription_rows(events)
    assert again == rows
    assert again is not rows
    assert again[0] is not rows[0]
    assert again_users is not users
    assert again_metrics is not metrics
    rows[0]["event_time"] = "changed"
    rows[0]["metric_name"] = "Enriched metric"
    users.add("new-user")
    metrics.add("new-metric")
    assert rows[2] == expected_first
    assert again == [expected_first, expected_second, expected_first]
    assert again_users == {"actor", "subscriber"}
    assert again_metrics == {"metric"}
    assert events == original
