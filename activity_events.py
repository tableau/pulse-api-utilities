"""Turn raw site activity log files into rows for the results table, CSV and Hyper extract.

No network and no Flask: everything here is a pure function of its inputs.
"""
import json

SUBSCRIPTION_CHANGE = 'metric_subscription_change'

# Keys of a row, in output order. The CSV and Hyper columns are built from this.
COLUMNS = [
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


def _extract_subscription_change(event, event_type):
    actor = event.get('actorUserLuid')
    metric_id = event.get('scopedMetricId')
    if not actor or not metric_id:
        return None
    event_time = (event.get('eventTime') or event.get('timestamp') or
                  event.get('createdAt') or event.get('time') or '')
    subscriber = event.get('subscriberUserLuid') or event.get('targetUserLuid') or actor
    return {
        'event_time': event_time,
        'event_type': event_type,
        'subscription_operation': event.get('subscriptionOperation', ''),
        'subscriber_user_id': subscriber,
        'subscriber_user_name': '',
        'metric_id': metric_id,
        'metric_name': '',
        'initiating_user_id': actor,
        'initiating_user_name': '',
    }


# event type -> how to turn one raw event into a row (or None to skip it)
EVENT_TYPES = {
    SUBSCRIPTION_CHANGE: _extract_subscription_change,
}


def parse_events(log_files):
    events = []
    for log_file in log_files:
        for line in log_file.strip().split('\n'):
            line = line.strip()
            if not line or line.startswith('=') or line.startswith('LOG FILE:'):
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return events


def _fill_names(row, user_names, metric_names):
    for id_key, name_key, names in (
            ('subscriber_user_id', 'subscriber_user_name', user_names),
            ('initiating_user_id', 'initiating_user_name', user_names),
            ('metric_id', 'metric_name', metric_names)):
        if row.get(id_key) and not row.get(name_key):
            row[name_key] = names.get(row[id_key], '')


def normalize_events(raw_logs_by_type, user_names=None, metric_names=None):
    """raw_logs_by_type: {event_type: [log file text, ...]} -> (columns, rows).

    user_names / metric_names map an ID to a display name; IDs not in the map get a blank name.
    """
    user_names = user_names or {}
    metric_names = metric_names or {}
    rows = []
    for event_type, log_files in raw_logs_by_type.items():
        extract = EVENT_TYPES[event_type]
        for event in parse_events(log_files):
            row = extract(event, event_type)
            if row is not None:
                _fill_names(row, user_names, metric_names)
                rows.append(row)
    return list(COLUMNS), rows
