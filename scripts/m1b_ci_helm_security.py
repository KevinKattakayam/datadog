#!/usr/bin/env python3
"""Executable Helm V2 render and fail-closed configuration checks."""
import subprocess
import sys
from pathlib import Path

import yaml

CHART = 'helm/observability-pipeline'
SECURE = {
    'processor.config.eventLedgerV2': 'true',
    'kafka.security.protocol': 'SASL_SSL',
    'kafka.security.mechanism': 'PLAIN',
    'kafka.security.trustedWriterAclVerified': 'true',
    'kafka.security.ingestorUsername': 'ingestor',
    'kafka.security.processorUsername': 'processor',
    'kafka.security.ingestorPasswordSecret': 'ingestor-secret',
    'kafka.security.processorPasswordSecret': 'processor-secret',
    'kafka.security.caSecret': 'kafka-ca',
    'kafka.rawTopicGeneration': 'broker-id',
    'processor.config.expectedTopicGeneration': 'kafka-id:0123456789abcdef0123456789abcdef',
}


def render(overrides):
    command = ['helm', 'template', 'm1b', CHART]
    for key, value in overrides.items():
        command += ['--set', f'{key}={value}']
    return subprocess.run(command, capture_output=True, text=True)


def verify(path):
    docs = [d for d in yaml.safe_load_all(Path(path).read_text()) if isinstance(d, dict)]
    deployments = {d['metadata']['name'].rsplit('-', 1)[-1]: d for d in docs if d.get('kind') == 'Deployment'}
    assert {'ingestor', 'processor'} <= deployments.keys()
    for principal in ('ingestor', 'processor'):
        pod = deployments[principal]['spec']['template']['spec']
        container = pod['containers'][0]
        env = {item['name']: item.get('value') for item in container['env']}
        volumes = {v['name']: v['secret']['secretName'] for v in pod['volumes'] if 'secret' in v}
        mounts = {v['name']: v for v in container['volumeMounts']}
        assert env['KAFKA_SECURITY_PROTOCOL'] == 'SASL_SSL'
        assert env['KAFKA_SASL_MECHANISM'] == 'PLAIN'
        assert env['KAFKA_SASL_USERNAME'] == principal
        assert env['KAFKA_SASL_PASSWORD_FILE'] == '/var/run/kafka-auth/password'
        assert env['KAFKA_TLS_CA_FILE'] == '/var/run/kafka-ca/ca.crt'
        assert volumes['kafka-auth'] == f'{principal}-secret'
        assert volumes['kafka-ca'] == 'kafka-ca'
        assert mounts['kafka-auth']['readOnly'] is True
        assert mounts['kafka-ca']['readOnly'] is True
        assert pod['volumes'][[v['name'] for v in pod['volumes']].index('kafka-auth')]['secret']['defaultMode'] == 0o440
    processor_env = {e['name']: e.get('value') for e in deployments['processor']['spec']['template']['spec']['containers'][0]['env']}
    assert processor_env['PROCESSOR_EVENT_LEDGER_V2'] == 'true'
    assert processor_env['PROCESSOR_TRUSTED_WRITER_ACL_VERIFIED'] == 'true'
    default = render({})
    assert default.returncode == 0
    default_docs = [d for d in yaml.safe_load_all(default.stdout) if isinstance(d, dict)]
    default_processor = next(d for d in default_docs if d.get('kind') == 'Deployment' and d['metadata']['name'].endswith('-processor'))
    default_env = {e['name']: e.get('value') for e in default_processor['spec']['template']['spec']['containers'][0]['env']}
    assert default_env['PROCESSOR_EVENT_LEDGER_V2'] == 'false'
    negative = (
        ('missing ACL assertion', {'kafka.security.trustedWriterAclVerified': 'false'}),
        ('plaintext transport', {'kafka.security.protocol': 'SASL_PLAINTEXT'}),
        ('missing CA', {'kafka.security.caSecret': ''}),
        ('shared principal', {'kafka.security.processorUsername': 'ingestor'}),
        ('shared Secret', {'kafka.security.processorPasswordSecret': 'ingestor-secret'}),
        ('missing generation', {'processor.config.expectedTopicGeneration': ''}),
    )
    for label, replacement in negative:
        result = render(SECURE | replacement)
        assert result.returncode != 0 and 'V2 ledger requires' in result.stderr, label
    print('PASS secure Secret-backed render, default-disabled ledger and six negative configurations')


if __name__ == '__main__':
    verify(sys.argv[1])
