from copy import deepcopy

import pytest

from scripts.rebuild_archived_dashboard import (
    build_market_read_models, digest, encode, preserve, restore, restore_history,
)
from test_read_models import _snapshot, _market_history


def archive(history=None):
    s = _snapshot()
    s.update(publication={"status": "confirmed"}, etfStockFlow={"basis": {
        "shareDate": s["asOf"], "pcfDate": "2026-08-07"}})
    for i in s["etfTerminal"]["instruments"]:
        i.update(nav=1, navDate=s["asOf"], shares=100)
    if history is None:
        history = _market_history()["rows"]
    p, m = build_market_read_models(s, market_history=history, require_materialized=True)
    raw = encode(s)
    return [s["asOf"], m["releaseId"], m, digest(raw), raw, encode(p["bootstrap"]),
            encode(p["radar"]), history]


def test_expired_artifact_restores_from_exact_published_inputs():
    args = archive()
    s = restore(*args)
    assert s["etfStockFlow"]["basis"]["pcfDate"] == "2026-08-07"
    assert s["marginSeries"]
    for idx in (0, 1, 3, 4, 5, 6):
        bad = args.copy()
        bad[idx] += b" " if isinstance(bad[idx], bytes) else "0"
        with pytest.raises(ValueError):
            restore(*bad)
    args[-1][0]["margin_balance"] += 1
    with pytest.raises(ValueError, match="projection"):
        restore(*args)


def test_recover_only_exact_original_history_after_late_backfill():
    rows = _market_history(count=40)["rows"]
    rows[0]["observed_at"] = "2026-08-06T09:00:00+08:00"
    rows[2]["observed_at"] = "2026-08-06T09:00:01+08:00"
    rows[5]["observed_at"] = "2026-08-07T01:00:00Z"
    history = {"asOf": "2026-08-06", "rows": rows}
    exact = archive(history)
    assert restore_history(*exact)[1] is history
    original = {**history, "rows": [r for i,r in enumerate(rows) if i not in (2,5)]}
    args = archive(original)
    base, pinned = restore_history(*args[:-1], history)
    assert pinned == original and len(history["rows"]) == 40
    assert base == restore(*args)
    for change in ({"margin_balance": 1}, {"observed_at": None},
                   {"observed_at": "2026-08-05T10:00:00"}, {"observed_at": "2026-08-07T01:00:00Z"}):
        bad = deepcopy(history)
        bad["rows"][1].update(change)
        with pytest.raises(ValueError):
            restore_history(*args[:-1], bad)


def test_only_missing_cells_may_change():
    old = {"groupPeriods": [], "instruments": [{"market": "SSE", "code": "001",
        "periods": {"2w": 0, "1m": None}, "estimatedCashPeriods": {"2w": 3}}]}
    new = deepcopy(old)
    row = new["instruments"][0]
    row["periods"]["1m"] = 4
    preserve(old, new)
    row["periods"]["2w"] = 1
    with pytest.raises(ValueError, match="known_value"):
        preserve(old, new)
    row["periods"]["2w"] = 0
    row["estimatedCashPeriods"]["2w"] = None
    with pytest.raises(ValueError, match="known_value"):
        preserve(old, new)


def test_first_snapshot_requires_original_identity_and_quality():
    from scripts.rebuild_archived_dashboard import verify_first_snapshot
    import json
    day, _, _, _, raw, _, _, rows = archive()
    base = json.loads(raw)
    history = {"asOf": day, "rows": rows[:10]}
    recipe = dict(sourceSha256=digest(raw), historySha256=digest(encode(history)))
    verify_first_snapshot(recipe, day, base, history)
    for change in ({"quality": {"fail": 1}}, {"asOf": "2026-08-05"}, {"gate": "blocked"},
                   {"publication": {"status": "pending"}},
                   {"publication": {"status": "confirmed", "targetAsOf": "2026-08-05"}}):
        altered = {**base, **change}
        with pytest.raises(ValueError, match="archive_snapshot_invalid"):
            verify_first_snapshot(dict(recipe, sourceSha256=digest(encode(altered))), day, altered, history)
    with pytest.raises(ValueError, match="archive_market_history_changed"):
        verify_first_snapshot(recipe, day, base, dict(history, rows=rows[:9]))
    with pytest.raises(ValueError, match="archive_snapshot_invalid"):
        verify_first_snapshot(dict(recipe, sourceSha256="0"*64), day, base, history)


@pytest.mark.parametrize("first", [False, True])
def test_pinned_r2_to_fenced_history(tmp_path, monkeypatch, first):
    import base64
    import json
    import os
    from pathlib import Path
    import subprocess
    import requests
    from scripts.activate_read_models import activate, verify_published_date
    from scripts.publish_read_models import build_upload_body
    from scripts.rebuild_archived_dashboard import CONTRACT, replay, verify_delivery
    from scripts.run_live_recovery import run_live_recovery
    from trading_desk.etf_rolling_refs import unpack_rolling_checkpoint
    from trading_desk.recovery_execution import build_recovery_plan
    from test_etf_rolling_anchor import rolling_production_fixture
    from test_historical_publication import AUTH

    base, inputs = rolling_production_fixture()
    day = base["asOf"]
    cal = inputs["calendar"]
    base["etfStockFlow"] = {"basis":{"shareDate":day,"pcfDate":"2026-08-06"}}
    for row in base["etfTerminal"]["instruments"]:
        row.update(shares=2200000000, nav=1, navDate=day)
    history = {"asOf":day, "rows":[]}
    views, old = build_market_read_models(base, market_history=history, require_materialized=True)
    _, latest = build_market_read_models(_snapshot(), require_materialized=True)
    raw = encode(base)
    snapshot = restore(day, old["releaseId"], old, digest(raw), raw,
                       encode(views["bootstrap"]), encode(views["radar"]), history)
    objects = {f"market-data/history/{day}/{digest(raw)}.json":raw}
    for name in ("bootstrap","radar"):
        objects[old["artifacts"][name]["key"]] = encode(views[name])
    refs = []
    for i, date in enumerate(cal["dates"], 1):
        for source, code, name in (("sse","510300","沪深300ETF华泰柏瑞"),("szse","159915","创业板ETF易方达")):
            key = f"market-data/normalized/{source}/etf_scale/{date}/{'a'*64}/data.csv"
            data = f"trade_date,market,instrument_code,instrument_name,shares\n{date},{source.upper()},{code},{name},{i*100000000}\n".encode()
            objects[key] = data
            refs.append(dict(sourceId=source, tradeDate=date, objectKey=key, sha256=digest(data)))
    if first:
        snapshot = base
        for name in ("bootstrap", "radar"):
            del objects[old["artifacts"][name]["key"]]
    local = tmp_path/"local"
    replay(snapshot, cal, refs, history, lambda r: objects[r["objectKey"]], local)
    wire = (local/"rolling-checkpoint.gz").read_bytes()
    checkpoint, _, _ = unpack_rolling_checkpoint(wire, digest(wire))
    build = digest(("b"*40).encode())
    recipe = dict(contract=CONTRACT, manifest=old, activeReleaseId=latest["releaseId"],
        resourcesUpperBound=dict(d1RowsRead=2000,d1RowsWritten=0,workerRequests=49,
                                 actionsMinutes=25,r2ClassB=47,r2ClassA=0,r2Bytes=0),
        snapshotSha256=digest(raw), sourceSha256=digest(encode(snapshot)), producerBuildSha=build,
        cacheSha256=checkpoint["cacheSha256"], calendar=cal, refs=refs)
    if first:
        recipe.pop("manifest")
        recipe.update(historyMode="first-snapshot-v1", historySha256=digest(encode(history)))
    key = f"daily-market-data:{day}:reconcile:v1"
    plan = build_recovery_plan(campaign_id="test",recovery_id="fixture-r2",run_key=key,
        data_dates=[day],required_stages=["dashboard","publish"],artifact_root=".recovery/archive",
        state_dir=".recovery/archive/state",max_dates=1,max_requests=49,deadline="2099-12-31T00:00:00.000Z",
        budget_manifest={"archiveRollingSource":recipe})
    def seed(name, value):
        path = tmp_path/name
        path.write_bytes(encode(value))
        return str(path)
    env = dict(os.environ, FLOW_FULL_FIXTURE_RUN_KEY=key, FLOW_FULL_FIXTURE_TARGET=day,
        FLOW_FULL_FIXTURE_OWNER="fixture-owner", FLOW_FULL_FIXTURE_REQUEST_LIMIT="140",
        FLOW_FIXTURE_ARCHIVE_BASE="1", FLOW_FULL_FIXTURE_ACTIVE_MANIFEST=seed("active",latest),
        FLOW_FULL_FIXTURE_EXTRA_RELEASE=seed("old",dict(manifest=old,status="SUPERSEDED")),
        FLOW_FULL_FIXTURE_HISTORY_INPUTS=seed("inputs",[dict(key=k,sha256=digest(v),
            base64=base64.b64encode(v).decode()) for k,v in objects.items()]))
    if first:
        env.pop("FLOW_FULL_FIXTURE_EXTRA_RELEASE")
    for name, value in dict(FLOW_INGEST_API_KEY="fixture-only", FLOW_CF_ACCESS_CLIENT_ID="fixture-id",
                            FLOW_CF_ACCESS_CLIENT_SECRET="fixture-secret",GITHUB_RUN_ID="123").items():
        monkeypatch.setenv(name,value)
    monkeypatch.setattr("scripts.run_live_recovery.time.sleep",lambda _:None)
    proc = subprocess.Popen(["node","--experimental-strip-types",
        str(Path(__file__).parents[2]/"web/tests/fixtures/full-pipeline-server.mjs")],
        env=env,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        port = proc.stdout.readline().strip()
        assert port.isdigit(), proc.stderr.read()
        origin = "http://127.0.0.1:"+port
        if first:
            conflict = requests.get(origin+"/api/v1/admin/history-snapshot", headers=AUTH,
                params={"date": day, "expectedSnapshotSha256": "0"*64}, timeout=5)
            assert conflict.status_code == 409
        result = run_live_recovery(plan=plan,expected_plan_hash=plan["planHash"],attempt=1,
            producer_build_sha=build,workspace_root=tmp_path,base_url=origin,allow_loopback_fixture=True)
        assert result["requestCount"] == (47 if first else 49)
        bundle = tmp_path/".recovery/archive/source-bundle"
        verify_delivery(plan,bundle,plan["planHash"],1,build,"123")
        with pytest.raises(ValueError, match="delivery_mismatch"):
            verify_delivery(plan,bundle,plan["planHash"],2,build,"123")
        source = dict(evidenceContract="flow-archive-publish-resume-v1",
            producerCommit="b"*40, previousRecoveryId=plan["recoveryId"], artifactName="market-data-recovery-source-123",
            previousPlanSha256=plan["planHash"], sourceRunId="123",
            sourceFingerprint=digest(encode(recipe)), expectedAttemptCount=1)
        resumed = build_recovery_plan(campaign_id="test", recovery_id="fixture-resume",run_key=key,
            data_dates=[day],required_stages=["dashboard","publish"],artifact_root=".recovery/resume",
            state_dir=".recovery/resume/state",max_dates=1,max_requests=49,deadline=plan["deadline"],
            budget_manifest={"archiveRollingSource":recipe,"publishSource":source})
        verify_delivery(resumed,bundle,resumed["planHash"],2,"c"*64,"123")
        import sys
        from scripts import measure_recovery_resources
        with monkeypatch.context() as patch:
            metrics = tmp_path/"resume-metrics.json"
            patch.setattr(sys, "argv", ["measure", "--start-epoch",seed("start",1),
                "--source-evidence",str(bundle/"recovery-evidence.json"),"--retained-archive-run","123",
                "--control-response",seed("control",dict(rowsRead=2,rowsWritten=1)),
                "--metrics",seed("stage",dict(workerRequests=6,r2Bytes=15,r2ClassA=1,r2ClassB=3)),
                "--output",str(metrics)])
            measure_recovery_resources.main()
            usage = json.loads(metrics.read_bytes())
            assert usage["workerRequests"] == 6 and usage["r2ClassB"] == 3
            assert usage["measurementBasis"]["priorCollector"]["workerRequests"] == (47 if first else 49)
            assert usage["measurementBasis"]["priorCollector"]["r2ClassB"] == (45 if first else 47)
            sys.argv[sys.argv.index("123")] = "456"
            with pytest.raises(ValueError, match="invalid_retained_archive_measurement"):
                measure_recovery_resources.main()
        for attempt, run in ((1,"123"), (2,"456")):
            with pytest.raises(ValueError, match="archive_resume_binding_invalid"):
                verify_delivery(resumed,bundle,resumed["planHash"],attempt,"c"*64,run)
        stats = requests.get(origin+"/fixture/stats",headers=AUTH,timeout=5).json()
        assert stats["r2Put"] == 0 and stats["r2Get"] == (45 if first else 47)
        assert (bundle/"rolling-checkpoint.gz").read_bytes() == wire
        payloads, manifest = build_market_read_models(snapshot,market_history=history,
            require_materialized=True,producer_build_sha=build,previous_manifest=latest,
            rolling_publication_input=dict(calendar=cal,checkpoint=wire,checkpoint_sha256=digest(wire),
                calculation_version=checkpoint["calculationVersion"]))
        for i,(name,desc) in enumerate(manifest["artifacts"].items()):
            body = build_upload_body(manifest,name,desc,encode(payloads[name]),finalize=i==6,
                                     activation_mode="stage_only")
            response = requests.post(origin+"/api/v1/admin/read-model-import",json=body,headers=AUTH,timeout=10)
            assert response.status_code == 200, response.text
        def publish(previous,active):
            return activate(origin,release_id=manifest["releaseId"],as_of=day,publish_history=True,
                            history_base=previous,history_active=active)
        with pytest.raises(RuntimeError,match="409"):
            publish("wrong",latest["releaseId"])
        with pytest.raises(RuntimeError,match="409"):
            publish(old["releaseId"],"wrong")
        absent = "ABSENT_DASHBOARD_V1"
        if not first:
            with pytest.raises(RuntimeError, match="409"):
                publish(absent, latest["releaseId"])
        fence = absent if first else old["releaseId"]
        activation = publish(fence,latest["releaseId"])
        assert publish(fence,latest["releaseId"])["status"] == "published_historical"
        assert activation["status"] == "published_historical"
        proof = verify_published_date(origin,manifest=manifest,active_release_id=latest["releaseId"])
        assert proof["status"] == "PASS"
        import sys
        from scripts.create_live_recovery_receipts import main as receipts
        from trading_desk.recovery_execution import estimate_recovery_budget, validate_recovery_plan
        from test_recovery_execution import CONFIG
        scope = validate_recovery_plan(plan)
        report = estimate_recovery_budget(scope=scope, config=CONFIG, retry_attempts=1)
        assert report["decision"] == "unknown_metrics"
        assert report["estimate"]["r2ClassB"] >= 47
        (tmp_path/"read-models-dashboard").mkdir()
        seed("read-models-dashboard/manifest.json",manifest)
        seed("dashboard-published-date.json",proof)
        out = tmp_path/".recovery/receipts"
        metrics = dict(recipe["resourcesUpperBound"],measurementStatus="MEASURED",
                       measuredAt="2026-10-03T02:00:00.000Z")
        monkeypatch.setattr(sys,"argv",["receipts","--plan",seed("plan",plan),
            "--expected-plan-hash",plan["planHash"],"--attempt","1","--producer-build-sha",build,
            "--source-dir",str(bundle),"--models-dir",str(tmp_path),"--evidence-dir",str(tmp_path),
            "--resource-metrics",seed("metrics",metrics),"--publish-run-id","456",
            "--active-before",str(bundle/"previous-release.json"),
            "--active-after",seed("dashboard-read-model-activation.json",activation),"--output-dir",str(out)])
        receipts()
        for stage in ("dashboard","publish"):
            receipt = json.loads((out/(stage+".json")).read_bytes())
            assert len(receipt["inputObjects"]) == (45 if first else 46)
            assert receipt["historical"]["activeBefore"] == receipt["historical"]["activeAfter"] == latest["releaseId"]
    finally:
        proc.terminate()
        proc.communicate(timeout=10)
