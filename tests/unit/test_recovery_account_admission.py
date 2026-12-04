"""Account admission is bounded, retains UNKNOWN, and cannot grant execution."""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import urllib.request

import pytest

from scripts.admit_recovery_account import DIMENSIONS, admit, validate_registration
from trading_desk.recovery_execution import build_recovery_plan

ROOT = Path(__file__).resolve().parents[2]


def inputs(revision=2):
    units = ('rows', 'rows', 'requests', 'minutes', 'bytes', 'operations', 'operations')
    evidence = {}
    for key, unit in zip(DIMENSIONS, units):
        period = {'kind': 'utc_day', 'start': '2026-10-03T00:00:00.000Z', 'end': '2026-10-04T00:00:00.000Z'}
        if key in ('actionsMinutes', 'r2ClassA', 'r2ClassB'):
            period = {'kind': 'calendar_month' if key == 'actionsMinutes' else 'billing_cycle',
                      'start': '2026-10-01T00:00:00.000Z', 'end': '2026-11-01T00:00:00.000Z'}
        if key == 'r2Bytes':
            period = dict(kind='instant', start='2026-10-03T02:00:00.000Z', end='2026-10-03T02:00:00.000Z')
        evidence[key] = dict(value=0, basis='measured', precision='exact', unit=unit,
            measuredAt='2026-10-03T02:00:00.000Z', scope='account', period=period)
    body = dict(operation='account_reconcile', operationId='a'*64, expectedRevision=revision,
                dryRun=False, evidence=evidence, evidenceReference='official-usage-sha256:'+'b'*64,
                evidenceContract='flow-account-evidence-v3')
    raw = json.dumps(body).encode()
    plan = build_recovery_plan(campaign_id='admit', recovery_id='admit-one',
        run_key='daily-market-data:2026-10-03:reconcile:v1', data_dates=['2026-10-02'],
        required_stages=['dashboard', 'publish'], artifact_root='.recovery/admit',
        state_dir='.recovery/admit/state', max_dates=1, max_requests=120,
        deadline='2099-01-01T00:00:00Z', budget_manifest={'accountAdmission':{
            'contractVersion':'flow-recovery-account-admission-v1',
            'requestSha256':hashlib.sha256(raw).hexdigest(),
            'resourcesUpperBound':dict.fromkeys(DIMENSIONS, 3)}})
    return plan, raw, body


def scenario(revision=2):
    plan, raw, body = inputs(revision)
    before = dict(contract='flow-budget-diagnostic-v1', initialized=True, revision=revision,
        executionAllowed=False, held=dict.fromkeys(DIMENSIONS, 2), settled=dict.fromkeys(DIMENSIONS, 0),
        caps=dict.fromkeys(DIMENSIONS, 100), reservationStatusCounts={'UNKNOWN':1})
    dry = dict(decision='account_reconciliation_prepared', remoteWrites=False, executionAllowed=False,
               expectedRevision=revision, evidenceReference=body['evidenceReference'])
    applied = dict(decision='account_reconciled', executionAllowed=False, revision=revision+1,
                   replayed=False, evidenceReference=body['evidenceReference'])
    after = {**before, 'revision':revision+1, 'evidenceReady':True, 'evidence':copy.deepcopy(body['evidence'])}
    return plan, raw, body, [before, dry, applied, after]


def test_bounded_dry_apply_readback_keeps_unknown():
    plan, raw, body, responses = scenario()
    calls = []
    def exchange(method, value):
        calls.append((method, value))
        return responses[len(calls)-1]
    result = admit(plan, raw, exchange)
    assert result == dict(status='ACCOUNT_HEADROOM_CHECKED', revision=3,
                          executionAllowed=False, taskReserved=False, requests=4)
    assert [c[0] for c in calls] == ['GET','POST','POST','GET']
    assert calls[1][1]['dryRun'] is True and calls[2][1] == body


@pytest.mark.parametrize('mutation', ['revision','unknown_cap','held','dry','apply','readback','after_cap'])
def test_conflicts_fail_closed_without_retries(mutation):
    plan, raw, _, responses = scenario()
    if mutation == 'revision': responses[0]['revision'] = 99
    if mutation == 'unknown_cap': responses[0]['caps']['r2Bytes'] = None
    if mutation == 'held': responses[0]['held']['d1RowsRead'] = 99
    if mutation == 'dry': responses[1]['remoteWrites'] = True
    if mutation == 'apply': responses[2]['revision'] = 99
    if mutation == 'readback': responses[3] = {**responses[3], 'held':dict.fromkeys(DIMENSIONS, 0)}
    if mutation == 'after_cap': responses[3] = {**responses[3], 'caps':dict.fromkeys(DIMENSIONS, 1)}
    calls = []
    def exchange(method, value):
        calls.append(method)
        return responses[len(calls)-1]
    with pytest.raises(ValueError): admit(plan, raw, exchange)
    assert len(calls) <= {'revision':1,'unknown_cap':1,'held':1,'dry':2,'apply':3,'readback':4,'after_cap':4}[mutation]


def test_hash_mismatch_has_no_network():
    plan, raw, _, _ = scenario()
    with pytest.raises(ValueError, match='request_hash'):
        admit(plan, raw+b' ', lambda *_: pytest.fail('network before local validation'))


def test_expired_plan_has_no_network():
    plan, raw, _ = inputs()
    plan['deadline'] = '2000-01-01T00:00:00Z'
    plan.pop('planHash')
    plan['planHash'] = hashlib.sha256(json.dumps(plan,ensure_ascii=False,sort_keys=True,
        separators=(',',':')).encode()).hexdigest()
    with pytest.raises(ValueError,match='plan_expired'):
        admit(plan,raw,lambda *_:pytest.fail('expired plan made network call'))


def test_lost_apply_response_never_retries_or_registers():
    plan, raw, _, responses = scenario()
    calls = []
    def exchange(method, value):
        calls.append(method)
        if len(calls) == 3: raise TimeoutError('fixture response lost')
        return responses[len(calls)-1]
    with pytest.raises(TimeoutError): admit(plan, raw, exchange)
    assert calls == ['GET','POST','POST']


def test_approval_expiring_during_dry_run_prevents_apply():
    plan, raw, _, responses = scenario()
    calls = []
    def guard():
        if len(calls) >= 2:
            raise ValueError('expired')
    def exchange(method, value):
        calls.append(method)
        return responses[len(calls)-1]
    with pytest.raises(ValueError,match='expired'):
        admit(plan,raw,exchange,check_authorization=guard)
    assert calls == ['GET','POST']


@pytest.mark.parametrize('field,value', [('reasonCode','!'),('approvalReference','bad space'),
    ('expectedUpdatedAt','not-a-date'),('expectedAttemptCount',-1),('previousStateJson','[]')])
def test_invalid_registration_is_rejected_locally(field,value):
    plan, _, _ = inputs()
    plan_json = json.dumps(plan)
    registration = dict(recoveryId=plan['recoveryId'],runKey=plan['runKey'],planSha256=plan['planHash'],
        scopeSha256=hashlib.sha256(plan_json.encode()).hexdigest(),planJson=plan_json,
        reasonCode='controlled_recovery',approvalReference='operator:approved',expectedAttemptCount=1,
        expectedUpdatedAt='2026-10-03T00:00:00Z',authorizedAt='2026-10-03T01:00:00Z',
        expiresAt='2099-01-01T00:00:00Z',previousStateJson='{}')
    validate_registration(plan,registration)
    registration[field] = value
    with pytest.raises(ValueError):
        validate_registration(plan,registration)


def test_real_shared_budget_http_sqlite_keeps_unknown():
    process = subprocess.Popen(['node','--experimental-strip-types',
        'web/tests/fixtures/shared-budget-server.mjs'], cwd=ROOT, env=os.environ.copy(),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        port = process.stdout.readline().strip()
        assert port.isdigit(), 'shared budget fixture did not start'
        root = 'http://127.0.0.1:'+port+'/budget'
        def exchange(method, body):
            data = None if body is None else json.dumps(body).encode()
            url = root + ('?operation=diagnostic_summary' if method == 'GET' else '')
            with urllib.request.urlopen(urllib.request.Request(url,data=data,method=method,
                headers={'Authorization':'Bearer fixture-only','Content-Type':'application/json'}),timeout=5) as response:
                return json.load(response)
        identity = dict(runKey='daily-market-data:2026-10-03:reconcile:v1',leaseOwner='owner',
                        attemptCount=1,targetDate='2026-10-02')
        v = {k:dict(value=2,basis='estimated',unit=u) for k,u in zip(DIMENSIONS,
                 ('rows','rows','requests','minutes','bytes','operations','operations'))}
        exchange('POST',{**identity,'operation':'reserve','operationId':'c'*64,'expectedRevision':0,'vector':v})
        exchange('POST',{**identity,'operation':'settle','operationId':'d'*64,'expectedRevision':1,
                         'outcome':'UNKNOWN','vector':v})
        plan, raw, _ = inputs(2)
        result = admit(plan,raw,exchange)
        assert result['status'] == 'ACCOUNT_HEADROOM_CHECKED'
        after = exchange('GET',None)
        assert after['reservationStatusCounts'] == {'UNKNOWN':1}
        assert after['held'] == dict.fromkeys(DIMENSIONS,2)
    finally:
        process.terminate()
        process.communicate(timeout=5)


@pytest.mark.parametrize('manifest', [{}, 'ops-budget/legacy.json'])
def test_workflow_admission_precedes_registration_and_is_opt_in(manifest):
    text = (ROOT/'.github/workflows/register-recovery-plan.yml').read_text()
    assert text.index('Check approved account headroom') < text.index('Register plan through')
    assert 'ACCOUNT_RECONCILIATION_BASE64: ${{ inputs.account_reconciliation_base64 }}' in text
    result = subprocess.run(['python3','scripts/admit_recovery_account.py','/dev/stdin'],cwd=ROOT,
        input=json.dumps({'budgetManifest':manifest}),capture_output=True,text=True,
        env={**os.environ,'ACCOUNT_RECONCILIATION_BASE64':''})
    assert result.returncode == 0 and json.loads(result.stdout)['status'] == 'LEGACY_NOT_REQUESTED'
