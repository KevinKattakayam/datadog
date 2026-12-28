#!/usr/bin/env python3
"""Write one fixture's HTTP inputs with one captured UTC Unix-second timestamp."""
import json
import sys
import time
from pathlib import Path


def write_inputs(directory, scenario, timestamp=None):
    directory = Path(directory)
    timestamp = int(time.time()) if timestamp is None else timestamp
    if type(timestamp) is not int or timestamp < 1_000_000_000 or timestamp > 9_999_999_999:
        raise ValueError('expected a Unix timestamp in seconds')
    if scenario == 'generation':
        inputs = {'input.json': {'schema_version': 2, 'name': 'm1b.generation', 'value': 3,
                  'unit': 'count', 'tags': {'a': 'b'}, 'timestamp': timestamp,
                  'host': 'generation-host', 'tenant_id': 'forged', 'event_id': 'event:topic-reused'}}
    elif scenario == 'compatibility':
        inputs = {
            'input-old-ingestor.json': {'schema_version': 2, 'name': 'm1b.compat.oldingestor',
                'value': 1, 'timestamp': timestamp, 'host': 'compat-host', 'tenant_id': 'forged',
                'event_id': 'event:compat-old'},
            'input-legacy-client.json': {'name': 'm1b.compat.legacyclient', 'value': 2,
                'timestamp': timestamp, 'host': 'compat-host', 'tenant_id': 'forged'},
            'input-v2-client.json': {'schema_version': 2, 'name': 'm1b.compat.v2client',
                'value': 3, 'timestamp': timestamp, 'host': 'compat-host', 'tenant_id': 'forged',
                'event_id': 'event:compat-v2'},
            'invalid-source.json': {'schema_version': 99, 'name': 'm1b.compat.invalid',
                'value': 4, 'timestamp': timestamp, 'host': 'compat-host'},
        }
    else:
        raise ValueError(f'unknown fixture: {scenario}')
    for name, payload in inputs.items():
        (directory/name).write_text(json.dumps(payload, separators=(',', ':')) + '\n')
    (directory/'fixture-timestamp-seconds.txt').write_text(f'{timestamp}\n')
    return inputs


if __name__ == '__main__':
    write_inputs(sys.argv[1], sys.argv[2])
