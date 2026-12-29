import base64
import hashlib
import json
from datetime import datetime, timedelta, timezone

import pytest
from scripts.import_exact_source_bundle import canonical_hash, execute, validate_manifest, validate_payload


def fixture():
    body = b'trade_date,market,instrument_code,shares\n2026-11-20,SZSE,159001,10000\n'
    raw = b'{"official":"fixture"}'
    sha = lambda b: hashlib.sha256(b).hexdigest()
    slot = {"source":"szse", "date":"2026-11-20", "rawSha256":sha(raw), "normalizedSha256":sha(body), "rows":1}
    artifact = {"sourceId":"szse", "dataset":"etf_scale", "requestedDate":slot["date"], "tradeDates":[slot["date"]],
        "sha256":sha(raw), "releaseId":"etf_scale:szse:2026-11-20:"+sha(raw)[:16], "rawContentBase64":base64.b64encode(raw).decode(),
        "normalized":[{"name":"data", "format":"csv", "rowCount":1, "sha256":sha(body), "tradeDates":[slot["date"]], "contentBase64":base64.b64encode(body).decode()}]}
    bundle = {"version":1,"history":{"runId":"fixture", "asOf":slot["date"], "finalize":False, "artifacts":[artifact]}}
    payload = json.dumps(bundle).encode()
    manifest = {"contract":"flow-exact-source-staging-v1", "payloadSha256":sha(payload),
        "expiresAt":(datetime.now(timezone.utc)+timedelta(hours=1)).isoformat(), "slots":[slot]}
    return manifest, payload, body


def test_preflight_never_sends_production_request(tmp_path):
    manifest, raw, _ = fixture()
    result = execute(manifest,raw,confirm="",headers={},report_path=tmp_path/'r.json',read=lambda *a,**k:pytest.fail('network'))
    assert result['status']=='PREFLIGHT' and not result['slots']


def test_apply_is_one_post_and_one_exact_readback_no_finalization(tmp_path):
    manifest,raw,body=fixture(); calls=[]
    def read(url,headers,*,data=None,limit=65536):
        calls.append((url,data))
        if data:
            h=json.loads(data)['history']
            assert h['finalize'] is False and 'snapshot' not in h and len(h['artifacts'])==1
            assert h['expectedArtifacts']==[h['artifacts'][0]['releaseId']]
            return b'{"status":"chunk_archived","asOf":"2026-11-20","artifacts":1}',{}
        assert 'indexed=1' in url and limit==2000000
        return body,{'x-flow-trade-date':'2026-11-20'}
    headers={'Authorization':'Bearer fixture','CF-Access-Client-Id':'id','CF-Access-Client-Secret':'secret','Content-Type':'application/json'}
    report=tmp_path/'r.json'
    assert execute(manifest,raw,confirm=canonical_hash(manifest),headers=headers,report_path=report,read=read)['status']=='VERIFIED'
    assert len(calls)==2
    with pytest.raises(ValueError,match='no_rerun'):
        execute(manifest,raw,confirm=canonical_hash(manifest),headers=headers,report_path=report,read=read)
    assert len(calls)==2


@pytest.mark.parametrize('fault',['expiry','duplicate','extra_slot','confirm','payload','finalize','snapshot','date','hash','rows'])
def test_reject_before_any_production_write(tmp_path,fault):
    manifest,raw,_=fixture()
    if fault=='expiry': manifest['expiresAt']='2000-01-01T00:00:00Z'
    if fault=='duplicate': manifest['slots']*=2
    if fault=='extra_slot': manifest['slots']*=5
    if fault=='payload': raw+=b' '
    if fault in {'finalize','snapshot','date','hash','rows'}:
        bundle=json.loads(raw); h=bundle['history']; a=h['artifacts'][0]
        if fault=='finalize': h['finalize']=True
        if fault=='snapshot': h['snapshot']={'asOf':'2026-11-20'}
        if fault=='date': a['tradeDates']=['2026-11-19']
        if fault=='hash': a['normalized'][0]['sha256']='0'*64
        if fault=='rows': a['normalized'][0]['rowCount']=2
        raw=json.dumps(bundle).encode();manifest['payloadSha256']=hashlib.sha256(raw).hexdigest()
    with pytest.raises((ValueError,KeyError)):
        execute(manifest,raw,confirm='0'*64 if fault=='confirm' else canonical_hash(manifest),headers={},
            report_path=tmp_path/'r.json',read=lambda *a,**k:pytest.fail('network'))


def test_lost_post_reply_preserves_unknown_and_does_not_retry(tmp_path):
    manifest,raw,_=fixture();calls=[]
    def read(*a,**k):
        calls.append(1);raise TimeoutError()
    headers={'Authorization':'Bearer fixture','CF-Access-Client-Id':'id','CF-Access-Client-Secret':'secret','Content-Type':'application/json'}
    report=tmp_path/'r.json'
    with pytest.raises(TimeoutError):
        execute(manifest,raw,confirm=canonical_hash(manifest),headers=headers,report_path=report,read=read)
    assert len(calls)==1 and json.loads(report.read_text())['slots'][0]['status']=='UNKNOWN'


def test_cli_rejects_untrusted_signed_url_without_leaking_it(tmp_path,monkeypatch,capsys):
    import sys
    from scripts.import_exact_source_bundle import main
    manifest,_,_=fixture()
    monkeypatch.setenv('EXACT_SOURCE_MANIFEST',json.dumps(manifest))
    monkeypatch.setenv('STAGING_GET_URL','https://evil.invalid/?secret=never-log')
    monkeypatch.setattr(sys,'argv',['import','--output',str(tmp_path/'r.json')])
    with pytest.raises(SystemExit): main()
    output=capsys.readouterr().out
    assert 'exact_source_staging_url_invalid' in output and 'never-log' not in output


def test_workflow_new_mode_is_opt_in_and_legacy_mode_stays_isolated():
    from pathlib import Path
    value=(Path(__file__).resolve().parents[2]/'.github/workflows/szse-single-archive-staging.yml').read_text()
    assert "if: github.ref == 'refs/heads/main' && github.run_attempt == '1'" in value
    assert "EXACT_SOURCE_MANIFEST: ${{ inputs.exact_source_manifest }}" in value
    # A colon followed by a space in a plain YAML scalar invalidates the entire workflow.
    install = value.split("      - name: Install workbook reader", 1)[1].split("      - name:", 1)[0]
    assert "if: inputs.exact_source_manifest != ''" in install
    assert "run: |\n          python3 -m pip install --only-binary=:all: openpyxl==" in install
    assert "if: inputs.exact_source_manifest == '' && inputs.verify_only == true" in value
    assert 'FLOW_SZSE_STAGING_GET_URL' in value and 'import_exact_source_bundle.py' in value


@pytest.mark.parametrize('fault',['ok','redirect','size','http'])
def test_real_http_transport_is_bounded_and_never_retries(fault):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread
    from scripts.import_exact_source_bundle import read_once
    calls=[]
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            calls.append(self.rfile.read(int(self.headers['Content-Length'])))
            assert self.headers['User-Agent']=='flow-exact-source-staging/1.0'
            self.send_response(302 if fault=='redirect' else 403 if fault=='http' else 200)
            self.send_header('Location','/must-not-follow')
            self.end_headers();self.wfile.write(b'x'*20 if fault=='size' else b'{}')
        def log_message(self,*args): pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=Thread(target=server.serve_forever,daemon=True);thread.start()
    try:
        args=(f'http://127.0.0.1:{server.server_port}/',{})
        if fault=='ok': assert read_once(*args,data=b'payload',limit=10)[0]==b'{}'
        else:
            with pytest.raises(ValueError): read_once(*args,data=b'payload',limit=10)
        assert calls==[b'payload']
    finally:
        server.shutdown();server.server_close();thread.join(timeout=2)
