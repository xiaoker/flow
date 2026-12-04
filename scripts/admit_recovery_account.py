"""Opt-in account reconciliation before recovery registration, without retries.

Reuses the shared-budget API. This is account headroom checking, NOT a task
reservation or permission to run a collector/publisher.
"""
from __future__ import annotations

import base64
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

DIMENSIONS = ('d1RowsRead', 'd1RowsWritten', 'workerRequests', 'actionsMinutes',
              'r2Bytes', 'r2ClassA', 'r2ClassB')
MAX_BYTES = 262144
MAX_REQUEST_BYTES = 16384  # Existing shared-budget route's body limit.


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_args):
        return None


def integer(value):
    return type(value) is int and value >= 0


def vector(value):
    if not isinstance(value, dict) or set(value) != set(DIMENSIONS) or not all(integer(v) for v in value.values()):
        raise ValueError('account_admission_invalid_vector')
    return value


def admit(plan, raw, exchange, *, check_authorization=None):
    """At most four API calls; an unclear write is never replayed."""
    from trading_desk.recovery_execution import validate_recovery_plan
    scope = validate_recovery_plan(plan)
    def live():
        if datetime.fromisoformat(scope.deadline.replace('Z', '+00:00')) <= datetime.now(timezone.utc):
            raise ValueError('account_admission_plan_expired')
        if check_authorization is not None:
            check_authorization()
    live()
    manifest = plan.get('budgetManifest')
    binding = manifest.get('accountAdmission') if isinstance(manifest, dict) else None
    if not isinstance(binding, dict) or set(binding) != {'contractVersion', 'requestSha256', 'resourcesUpperBound'}:
        raise ValueError('account_admission_binding_missing')
    if binding['contractVersion'] != 'flow-recovery-account-admission-v1':
        raise ValueError('account_admission_contract')
    if not 0 < len(raw) <= MAX_REQUEST_BYTES or hashlib.sha256(raw).hexdigest() != binding['requestSha256']:
        raise ValueError('account_admission_request_hash')
    cost = vector(binding['resourcesUpperBound'])
    body = json.loads(raw)
    keys = {'operation', 'operationId', 'expectedRevision', 'dryRun', 'evidence', 'evidenceReference', 'evidenceContract'}
    if (not isinstance(body, dict) or set(body) != keys or body['operation'] != 'account_reconcile'
            or body['dryRun'] is not False or body['evidenceContract'] != 'flow-account-evidence-v3'
            or not integer(body['expectedRevision'])
            or not re.fullmatch('[a-f0-9]{64}', str(body['operationId']))):
        raise ValueError('account_admission_request_contract')
    if len(json.dumps(body, separators=(',', ':')).encode()) > MAX_REQUEST_BYTES:
        raise ValueError('account_admission_request_size')
    evidence = body['evidence']
    if not isinstance(evidence, dict) or set(evidence) != set(DIMENSIONS):
        raise ValueError('account_admission_evidence_missing')
    for metric in evidence.values():
        if not isinstance(metric, dict) or not integer(metric.get('value')):
            raise ValueError('account_admission_evidence_unknown')
        expected = {'value', 'basis', 'unit', 'measuredAt', 'scope', 'period', 'precision'}
        if metric.get('precision') == 'conservative_upper':
            expected |= {'lowerBound', 'boundReference'}
        if set(metric) != expected:
            raise ValueError('account_admission_evidence_contract')
    before = exchange('GET', None)
    if (before.get('contract') != 'flow-budget-diagnostic-v1' or before.get('initialized') is not True
            or before.get('revision') != body['expectedRevision'] or before.get('executionAllowed') is not False):
        raise ValueError('account_admission_revision_or_contract')
    held, settled, caps = (vector(before.get(k)) for k in ('held', 'settled', 'caps'))
    statuses = before.get('reservationStatusCounts')
    if not isinstance(statuses, dict) or not all(integer(v) for v in statuses.values()):
        raise ValueError('account_admission_unknown_occupancy')
    for key in DIMENSIONS:
        if evidence[key]['value'] + held[key] + settled[key] + cost[key] > caps[key]:
            raise ValueError('account_admission_insufficient_headroom')
    dry = exchange('POST', {**body, 'dryRun': True})
    if (dry.get('decision') != 'account_reconciliation_prepared' or dry.get('remoteWrites') is not False
            or dry.get('executionAllowed') is not False or dry.get('expectedRevision') != body['expectedRevision']
            or dry.get('evidenceReference') != body['evidenceReference']):
        raise ValueError('account_admission_dry_run_unconfirmed')
    live()  # GET/dry-run may have consumed the remaining approval lifetime.
    applied = exchange('POST', body)
    if (applied.get('decision') != 'account_reconciled' or applied.get('executionAllowed') is not False
            or applied.get('revision') != body['expectedRevision'] + 1 or applied.get('replayed') is not False
            or applied.get('evidenceReference') != body['evidenceReference']):
        raise ValueError('account_admission_apply_unknown')
    after = exchange('GET', None)
    if (after.get('contract') != 'flow-budget-diagnostic-v1' or after.get('initialized') is not True
            or after.get('revision') != applied['revision'] or after.get('evidenceReady') is not True
            or after.get('executionAllowed') is not False or after.get('held') != held
            or after.get('settled') != settled
            or after.get('reservationStatusCounts') != before.get('reservationStatusCounts')):
        raise ValueError('account_admission_readback_unknown')
    after_caps = vector(after.get('caps'))
    observed = after.get('evidence')
    if not isinstance(observed, dict) or set(observed) != set(DIMENSIONS):
        raise ValueError('account_admission_readback_evidence_unknown')
    for key in DIMENSIONS:
        metric = observed[key]
        if (not isinstance(metric, dict) or not integer(metric.get('value'))
                or metric['value'] + held[key] + settled[key] + cost[key] > after_caps[key]):
            raise ValueError('account_admission_readback_headroom')
    return {'status': 'ACCOUNT_HEADROOM_CHECKED', 'revision': after['revision'],
            'executionAllowed': False, 'taskReserved': False, 'requests': 4}


def validate_registration(plan, value):
    """Pure preflight matching existing Worker registration field constraints."""
    identifier = r'[A-Za-z0-9:_./-]{1,200}'
    instant = r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z'
    for key in ('recoveryId', 'approvalReference'):
        if not re.fullmatch(identifier, str(value.get(key, ''))):
            raise ValueError('account_admission_registration_identifier')
    if not re.fullmatch(r'[A-Za-z0-9._:-]{1,160}', str(value.get('reasonCode', ''))):
        raise ValueError('account_admission_registration_reason')
    for key in ('expectedUpdatedAt', 'authorizedAt', 'expiresAt'):
        if not re.fullmatch(instant, str(value.get(key, ''))):
            raise ValueError('account_admission_registration_time')
        datetime.fromisoformat(value[key].replace('Z', '+00:00'))
    attempt = value.get('expectedAttemptCount')
    if not integer(attempt) or attempt > 9007199254740991:
        raise ValueError('account_admission_registration_attempt')
    prior = value.get('previousStateJson')
    if not isinstance(prior, str) or len(prior.encode()) > 200000 or not isinstance(json.loads(prior), dict):
        raise ValueError('account_admission_registration_previous_state')
    if (value.get('recoveryId') != plan.get('recoveryId') or value.get('runKey') != plan.get('runKey')
            or value.get('planSha256') != plan.get('planHash')
            or not isinstance(value.get('planJson'), str) or json.loads(value['planJson']) != plan
            or hashlib.sha256(value['planJson'].encode()).hexdigest() != value.get('scopeSha256')):
        raise ValueError('account_admission_registration_plan_binding')
    if value.get('supersedesRecoveryId') is not None and not re.fullmatch(identifier, str(value['supersedesRecoveryId'])):
        raise ValueError('account_admission_registration_supersedes')


def main():
    plan = json.loads(Path(sys.argv[1]).read_bytes())
    encoded = os.environ.get('ACCOUNT_RECONCILIATION_BASE64', '')
    manifest = plan.get('budgetManifest')
    binding = manifest.get('accountAdmission') if isinstance(manifest, dict) else None
    if not encoded and binding is None:
        print(json.dumps({'status': 'LEGACY_NOT_REQUESTED', 'executionAllowed': False}))
        return
    # Validate every local binding before touching the control plane.
    if len(encoded) > 4 * ((MAX_REQUEST_BYTES + 2) // 3):
        raise ValueError('account_admission_request_size')
    raw = base64.b64decode(encoded, validate=True)
    registration = json.loads((Path(sys.argv[1]).parent / 'register.json').read_bytes())
    validate_registration(plan, registration)
    authorized = datetime.fromisoformat(os.environ['AUTHORIZED_AT'].replace('Z', '+00:00'))
    expires = datetime.fromisoformat(os.environ['EXPIRES_AT'].replace('Z', '+00:00'))
    deadline = datetime.fromisoformat(plan['deadline'].replace('Z', '+00:00'))
    def check_authorization():
        if not authorized <= datetime.now(timezone.utc) < expires <= deadline:
            raise ValueError('account_admission_approval_expired_or_invalid')
    check_authorization()
    root = os.environ.get('FLOW_PUBLIC_URL', 'https://flow.xiaoker.com')
    if root != 'https://flow.xiaoker.com':
        raise ValueError('account_admission_origin')
    headers = {'Authorization': 'Bearer ' + os.environ['FLOW_INGEST_API_KEY'],
        'CF-Access-Client-Id': os.environ['FLOW_CF_ACCESS_CLIENT_ID'],
        'CF-Access-Client-Secret': os.environ['FLOW_CF_ACCESS_CLIENT_SECRET'],
        'Content-Type': 'application/json', 'User-Agent': 'flow-recovery-account-admission/1.0'}
    opener = build_opener(NoRedirect())
    calls = 0
    def exchange(method, payload):
        nonlocal calls
        calls += 1
        if calls > 4:
            raise ValueError('account_admission_request_limit')
        url = root + '/api/v1/admin/pipeline-window/budget'
        if method == 'GET':
            url += '?operation=diagnostic_summary'
        data = None if payload is None else json.dumps(payload, separators=(',', ':')).encode()
        try:
            with opener.open(Request(url, data=data, headers=headers, method=method), timeout=20) as reply:
                wire = reply.read(MAX_BYTES + 1)
                if reply.status != 200 or len(wire) > MAX_BYTES:
                    raise ValueError('account_admission_response_unconfirmed')
                value = json.loads(wire)
                if not isinstance(value, dict):
                    raise ValueError('account_admission_response_shape')
                return value
        except HTTPError as error:
            raise ValueError(f'account_admission_http_{error.code}') from None
    result = admit(plan, raw, exchange, check_authorization=check_authorization)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except Exception:
        # Bodies/URLs/credentials are never logged. An attempted reconciliation
        # may have committed; retain its operationId and stop registration.
        raise SystemExit('account admission unconfirmed; stop, preserve operation identity, do not retry') from None
