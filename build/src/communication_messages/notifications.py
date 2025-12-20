from datetime import datetime


def prepare_notification(notification, level, description, description_business, extra=None):
    notification_data = {
        'source': 'Provision-Service',
        'name': notification,
        'level': level,
        'description': description,
        'description_business': description_business,
        'timestamp': datetime.now().isoformat(),
    }
    if extra is not None:
        notification_data['extra'] = {
            'namespace': extra.get('namespace', 'default-namespace'),
            'pod': extra.get('pod', 'default-pod'),
            'logs': extra.get('logs', []),
            'other': extra.get('other', 'none'),
        }
    return notification_data
