import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from activity_events import COLUMN_DEFS, normalize_events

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


NEW_COLUMNS = [
    'action',
    'subpage',
    'embedding_web_component',
    'definition_id',
    'definition_name',
    'data_source_id',
    'data_source_name',
]


def test_columns_start_with_the_nine_legacy_columns_then_the_seven_new_ones():
    columns, _ = normalize_events({SUBSCRIPTION: [log_file(subscription_event())]})

    assert columns == LEGACY_COLUMNS + NEW_COLUMNS


def test_every_column_has_a_label_and_the_column_defs_match_the_returned_columns():
    columns, _ = normalize_events({SUBSCRIPTION: [log_file(subscription_event())]})

    assert [c['key'] for c in COLUMN_DEFS] == columns
    assert all(c['label'] for c in COLUMN_DEFS)


def test_legacy_column_labels_are_the_previous_csv_headers():
    labels = [c['label'] for c in COLUMN_DEFS[:9]]

    assert labels == [
        'Event Time', 'Event Type', 'Subscription Operation', 'Subscriber User ID',
        'Subscriber User Name or email', 'Metric ID', 'Metric Name',
        'Initiating User ID', 'Initiating User Name']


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
        'action': '',
        'subpage': '',
        'embedding_web_component': '',
        'definition_id': '',
        'definition_name': '',
        'data_source_id': '',
        'data_source_name': '',
    }]


def test_subscription_rows_carry_a_blank_value_for_every_new_column():
    _, rows = normalize_events({SUBSCRIPTION: [log_file(subscription_event())]})

    assert [rows[0][key] for key in NEW_COLUMNS] == [''] * len(NEW_COLUMNS)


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
