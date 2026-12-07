import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from activity_events import normalize_events

SUBSCRIPTION = 'metric_subscription_change'
ACTOR = 'aaaaaaaa-0000-0000-0000-000000000001'
OTHER_USER = 'aaaaaaaa-0000-0000-0000-000000000002'
METRIC = 'bbbbbbbb-0000-0000-0000-000000000001'


def log_file(*events):
    """A downloaded log file: one JSON object per line."""
    return '\n'.join(json.dumps(e) for e in events) + '\n'


def subscription_event(**overrides):
    event = {
        'eventTime': '2026-12-01T10:00:00Z',
        'actorUserLuid': ACTOR,
        'scopedMetricId': METRIC,
        'subscriptionOperation': 'FOLLOW_OPERATION_FOLLOW',
    }
    event.update(overrides)
    return event


LEGACY_COLUMNS = [
    'event_time',
    'event_type',
    'subscription_operation',
    'subscriber_user_id',
    'subscriber_user_name',
    'metric_id',
    'metric_name',
    'initiating_user_id',
    'initiating_user_name',
]


def test_columns_are_the_nine_legacy_columns_in_their_current_order():
    columns, _ = normalize_events({SUBSCRIPTION: [log_file(subscription_event())]})

    assert columns == LEGACY_COLUMNS


def test_subscription_event_becomes_a_row_with_the_expected_values():
    _, rows = normalize_events({SUBSCRIPTION: [log_file(subscription_event())]})

    assert rows == [{
        'event_time': '2026-12-01T10:00:00Z',
        'event_type': SUBSCRIPTION,
        'subscription_operation': 'FOLLOW_OPERATION_FOLLOW',
        'subscriber_user_id': ACTOR,
        'subscriber_user_name': '',
        'metric_id': METRIC,
        'metric_name': '',
        'initiating_user_id': ACTOR,
        'initiating_user_name': '',
    }]


def test_user_and_metric_names_are_filled_from_the_name_maps():
    _, rows = normalize_events(
        {SUBSCRIPTION: [log_file(subscription_event(subscriberUserLuid=OTHER_USER))]},
        user_names={ACTOR: 'Actor Name', OTHER_USER: 'Other Name'},
        metric_names={METRIC: 'Revenue'},
    )

    assert rows[0]['initiating_user_name'] == 'Actor Name'
    assert rows[0]['subscriber_user_name'] == 'Other Name'
    assert rows[0]['metric_name'] == 'Revenue'
    assert rows[0]['subscriber_user_id'] == OTHER_USER


def test_ids_missing_from_the_name_maps_get_blank_names():
    _, rows = normalize_events({SUBSCRIPTION: [log_file(subscription_event())]},
                               user_names={}, metric_names={})

    assert rows[0]['initiating_user_name'] == ''
    assert rows[0]['metric_name'] == ''


# Characterization: these pin behaviour carried over from the old route, so they passed on first run.

def test_subscription_events_without_an_actor_or_a_metric_are_skipped():
    no_actor = subscription_event(actorUserLuid='')
    no_metric = subscription_event(scopedMetricId=None)

    _, rows = normalize_events({SUBSCRIPTION: [log_file(no_actor, no_metric, subscription_event())]})

    assert len(rows) == 1


def test_non_json_and_header_lines_in_a_log_file_are_ignored():
    text = ('=' * 20 + '\nLOG FILE: a.log\nnot json at all\n'
            + json.dumps(subscription_event()) + '\n')

    _, rows = normalize_events({SUBSCRIPTION: [text]})

    assert len(rows) == 1


def test_subscriber_is_the_target_user_when_present_otherwise_the_actor():
    _, rows = normalize_events({SUBSCRIPTION: [log_file(
        subscription_event(targetUserLuid=OTHER_USER), subscription_event())]})

    assert [r['subscriber_user_id'] for r in rows] == [OTHER_USER, ACTOR]
