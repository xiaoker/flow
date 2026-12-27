"""R2 dashboard replay: offline CLI and bounded, read-only Collector adapter.

Inputs are pinned exports: snapshot and manifest hashes from the history and
selected release rows; bootstrap/radar from their immutable artifact paths;
official calendar, normalized partition refs and compact market history rows.
Output is a NEW local rolling source, never a retained Collector identity.
"""
import argparse
import os
import re
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

from scripts.build_rolling_etf_candidate import read_bounded, write_source_bundle
from trading_desk.etf_replay import MAX_SOURCE_BYTES, REPLAY_CONTRACT
from trading_desk.etf_rolling_refs import (
    MAX_DAILY_CACHE_BYTES, MAX_INITIAL_ROLLING_ARCHIVE_READS, build_rolling_candidate,
    encode_daily_cache, pack_rolling_checkpoint, select_rolling_refs,
)
from trading_desk.read_models import (
    MARKET_READ_MODEL_NAMES, MAX_READ_MODEL_BYTES, build_market_read_models,
    canonical_json_bytes as encode,
)


def digest(data):
    return sha256(data).hexdigest()


def identities(terminal):
    result = {}
    for row in terminal["instruments"]:
        key = row["market"], row["code"]
        if key in result:
            raise ValueError("duplicate_etf")
        result[key] = ([row[k] for k in ("name", "category", "groupType", "shares",
                                         "nav", "navDate", "includeInGroup")],
                       row["periods"]["1d"])
    if not result:
        raise ValueError("empty_universe")
    return result


def restore(day, release_id, manifest, snapshot_hash, raw, bootstrap, radar, history):
    body = dict(manifest)
    if (body.pop("manifestSha256") != digest(encode(body))
            or manifest["schemaVersion"] != 3 or manifest["slot"] != "dashboard"
            or manifest["asOf"] != day or manifest["releaseId"] != release_id
            or set(manifest["artifacts"]) != set(MARKET_READ_MODEL_NAMES)
            or digest(raw) != snapshot_hash):
        raise ValueError("archive_identity_mismatch")
    for name, data in (("bootstrap", bootstrap), ("radar", radar)):
        ref = manifest["artifacts"][name]
        if (ref["key"] != f"market-data/releases/{day}/{release_id}/{name}.json"
                or len(data) != ref["bytes"] or digest(data) != ref["sha256"]):
            raise ValueError("archive_view_mismatch")
    snapshot = json.loads(raw)
    base = json.loads(bootstrap)
    base.pop("etfSearch")
    base["etfTerminal"] = json.loads(radar)["data"]["etfTerminal"]
    if (any(x["asOf"] != day or x["publication"]["status"] != "confirmed"
            for x in (snapshot, base))
            or snapshot["observedAt"] != base["observedAt"]
            or identities(snapshot["etfTerminal"]) != identities(base["etfTerminal"])):
        raise ValueError("archive_daily_mismatch")
    base["etfStockFlow"] = snapshot["etfStockFlow"]
    _, rebuilt = build_market_read_models(base, market_history=history, require_materialized=True)
    if (any(rebuilt[k] != manifest[k] for k in ("sourceDates", "marketHistory", "quality",
                                                "publication", "observedAt"))
            or any(rebuilt["artifacts"][k]["sha256"] != ref["sha256"]
                   for k, ref in manifest["artifacts"].items())):
        raise ValueError("archive_projection_mismatch")
    return base


def restore_history(day, release_id, manifest, snapshot_hash, raw, bootstrap, radar, history):
    """Keep the exact history verified against all original views for downstream replay."""
    args = day, release_id, manifest, snapshot_hash, raw, bootstrap, radar
    try:
        return restore(*args, history), history
    except ValueError as exc:
        if str(exc) != "archive_projection_mismatch":
            raise

    # A later backfill can add older trading dates. Never guess a subset or undo revisions.
    rows = history["rows"]
    count = manifest["marketHistory"]["archiveDates"]
    if history["asOf"] != day or not 0 < count < len(rows):
        raise ValueError("archive_projection_mismatch")

    def instant(value):
        if not isinstance(value, str):
            raise ValueError("archive_history_timestamp_invalid")
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is None:
            raise ValueError("archive_history_timestamp_invalid")
        return stamp

    cutoff = instant(manifest["observedAt"])
    dates = [row["trade_date"] for row in rows]
    if dates != sorted(set(dates)) or dates[-1] > day:
        raise ValueError("archive_history_date_invalid")
    original = [row for row in rows if instant(row.get("observed_at")) <= cutoff]
    if len(original) != count:
        raise ValueError("archive_projection_mismatch")
    pinned = {**history, "rows": original}
    return restore(*args, pinned), pinned


def preserve(before, after):
    for table, key in (("instruments", lambda r: (r["market"], r["code"])),
                       ("groupPeriods", lambda r: (r["groupType"], r["name"]))):
        def index(terminal):
            rows = terminal[table]
            result = {key(r): r for r in rows}
            if len(result) != len(rows):
                raise ValueError("archive_duplicate_key")
            return result
        old, new = index(before), index(after)
        if old.keys() != new.keys():
            raise ValueError("archive_membership_changed")
        for k, row in old.items():
            if (row.get("estimatedCashPeriods") != new[k].get("estimatedCashPeriods")
                    or any(v is not None and new[k]["periods"].get(p) != v
                           for p, v in row["periods"].items())):
                raise ValueError("archive_known_value_changed")


def replay(base, calendar, refs, history, read, output):
    day = base["asOf"]
    selected, _ = select_rolling_refs(calendar, day, refs)
    plan, result, nodes = build_rolling_candidate(
        base, calendar, selected, [], {}, read=read, calculation_version=REPLAY_CONTRACT,
        max_archive_reads=MAX_INITIAL_ROLLING_ARCHIVE_READS)
    if result is None or plan["blocked"] or len(selected) != MAX_INITIAL_ROLLING_ARCHIVE_READS:
        raise ValueError("archive_incomplete")
    preserve(base["etfTerminal"], result["etfTerminal"])
    rb, cb = encode(selected), encode_daily_cache(nodes)
    wire = pack_rolling_checkpoint(dict(version=1, asOf=day, calculationVersion=REPLAY_CONTRACT,
        officialCalendar=calendar, refsSha256=digest(rb), cacheSha256=digest(cb)), rb, cb)
    write_source_bundle(output, base, calendar, wire, REPLAY_CONTRACT)
    (output / "market-history.json").write_bytes(encode(history))


CONTRACT = "flow-r2-rolling-source-v1"
REQUESTS = MAX_INITIAL_ROLLING_ARCHIVE_READS + 5
FILES = ("dashboard-snapshot.json", "market-history.json", "rolling-checkpoint.gz",
         "rolling-calendar.json", "rolling-publication-input.json", "previous-release.json",
         "stock-flow-history-status.json")


def first_snapshot(recipe):
    return recipe.get("historyMode") == "first-snapshot-v1"


def recipe_for(scope, build):
    budget = scope.budget_manifest
    recipe = budget["archiveRollingSource"]
    if (set(budget).intersection({"archivePhase0Source", "publishSource", "rollingPreparation"})
            or tuple(scope.required_stages) != ("dashboard", "publish")
            or len(scope.data_dates) != 1 or scope.max_dates != 1 or scope.max_requests < REQUESTS
            or not isinstance(recipe, dict) or recipe.get("contract") != CONTRACT
            or recipe.get("producerBuildSha") != build):
        raise ValueError("archive_scope_invalid")
    day = scope.data_dates[0]
    if first_snapshot(recipe):
        if ("manifest" in recipe or not re.fullmatch(r"[a-f0-9]{64}", recipe.get("historySha256", ""))
                or not recipe.get("activeReleaseId")):
            raise ValueError("archive_first_pin_invalid")
    elif "historyMode" in recipe or not isinstance(recipe.get("manifest"), dict):
        raise ValueError("archive_scope_invalid")
    m = recipe.get("manifest")
    bounds = recipe.get("resourcesUpperBound")
    if (not isinstance(bounds, dict) or set(bounds) != {"d1RowsRead", "d1RowsWritten",
            "workerRequests", "actionsMinutes", "r2Bytes", "r2ClassA", "r2ClassB"}
            or any(type(n) is not int or n < 0 for n in bounds.values())
            or not REQUESTS <= bounds["workerRequests"] <= scope.max_requests
            or bounds["r2ClassB"] < REQUESTS - 2 or bounds["actionsMinutes"] < 25
            or bounds["d1RowsRead"] < 750 + 4):
        raise ValueError("archive_resource_bounds_invalid")
    if m is not None and (m["asOf"] != day or m["slot"] != "dashboard" or m["schemaVersion"] != 3
            or m["manifestSha256"] != digest(encode({k:v for k,v in m.items() if k != "manifestSha256"}))):
        raise ValueError("archive_pin_invalid")
    if (not re.fullmatch(r"[a-f0-9]{64}", recipe["snapshotSha256"])
            or not re.fullmatch(r"[a-f0-9]{64}", recipe["sourceSha256"])
            or len(encode(recipe["calendar"])) > 65536
            or not re.fullmatch(r"[a-f0-9]{64}", recipe["cacheSha256"])):
        raise ValueError("archive_pin_invalid")
    refs, missing = select_rolling_refs(recipe["calendar"], day, recipe["refs"])
    if missing or refs != recipe["refs"] or len(refs) != MAX_INITIAL_ROLLING_ARCHIVE_READS:
        raise ValueError("archive_window_invalid")
    return recipe


def verify_first_snapshot(recipe, day, base, history):
    quality = base.get("quality", {})
    if (base.get("asOf") != day or base.get("publication", {}).get("status") != "confirmed"
            or base["publication"].get("targetAsOf", day) != day
            or base.get("gate") not in ("pass", "conditional_pass")
            or type(quality.get("fail")) is not int or quality["fail"] != 0
            or not base.get("observedAt") or digest(encode(base)) != recipe["sourceSha256"]):
        raise ValueError("archive_snapshot_invalid")
    identities(base["etfTerminal"])
    dates = [r["trade_date"] for r in history["rows"]]
    if (history["asOf"] != day or dates != sorted(set(dates)) or any(d > day for d in dates)
            or digest(encode(history)) != recipe["historySha256"]):
        raise ValueError("archive_market_history_changed")


def evidence_for(scope, build, attempt, run, root):
    from trading_desk.etf_rolling_refs import unpack_rolling_checkpoint
    recipe = recipe_for(scope, build)
    day = scope.data_dates[0]
    if not re.fullmatch(r"[1-9][0-9]*", run):
        raise ValueError("archive_collector_id_invalid")
    data = {name: read_bounded(root/name, MAX_DAILY_CACHE_BYTES) for name in FILES}
    proof = json.loads(data["rolling-publication-input.json"])
    checkpoint, refs, cache = unpack_rolling_checkpoint(data["rolling-checkpoint.gz"], proof["checkpointSha256"])
    active = json.loads(data["previous-release.json"])
    history = json.loads(data["market-history.json"])
    base = json.loads(data["dashboard-snapshot.json"])
    if (base["asOf"] != day or base["publication"]["status"] != "confirmed"
            or active["releaseId"] != recipe["activeReleaseId"] or active["asOf"] <= day
            or active["slot"] != "dashboard"
            or digest(data["dashboard-snapshot.json"]) != recipe["sourceSha256"]
            or checkpoint["asOf"] != day or checkpoint["calculationVersion"] != REPLAY_CONTRACT
            or digest(cache) != recipe["cacheSha256"] or json.loads(refs) != recipe["refs"]
            or json.loads(data["rolling-calendar.json"]) != recipe["calendar"]
            or checkpoint["officialCalendar"] != recipe["calendar"]
            or json.loads(data["stock-flow-history-status.json"]) != {
                "schemaVersion": 1, "status": "NOT_REQUIRED", "asOf": day}):
        raise ValueError("archive_bundle_binding_invalid")
    _, original = build_market_read_models(base, market_history=history, require_materialized=True)
    m = recipe.get("manifest")
    if first_snapshot(recipe):
        verify_first_snapshot(recipe, day, base, history)
    elif (original["marketHistory"] != m["marketHistory"] or original["sourceDates"] != m["sourceDates"]
            or any(original["artifacts"][name]["sha256"] != m["artifacts"][name]["sha256"]
                   for name in MARKET_READ_MODEL_NAMES)):
        raise ValueError("archive_market_history_changed")
    fingerprint = digest(encode(recipe))
    objects = [{"key": r["objectKey"], "sha256": r["sha256"], "sourceDates": [r["tradeDate"]],
                "sourceFingerprint": fingerprint} for r in recipe["refs"]]
    provenance = {"contractVersion": CONTRACT, "snapshotSha256": recipe["snapshotSha256"]}
    if first_snapshot(recipe):
        provenance.update(historyMode=recipe["historyMode"], historySha256=recipe["historySha256"])
        objects.append(dict(key=f"market-data/history/{day}/{recipe['snapshotSha256']}.json",
                            sha256=recipe["snapshotSha256"], sourceDates=[day], sourceFingerprint=fingerprint))
    for name in (() if first_snapshot(recipe) else ("bootstrap", "radar")):
        ref = m["artifacts"][name]
        objects.append(dict(key=ref["key"], sha256=ref["sha256"], sourceDates=[day],
                            sourceFingerprint=fingerprint))
    return dict(schemaVersion=1, status="READY", recoveryId=scope.recovery_id, planHash=scope.plan_hash,
        runKey=scope.run_key, targetDate=day, attemptCount=attempt, producerBuildSha=build,
        collectorRunId=run, sourceFingerprint=fingerprint, requestCount=REQUESTS-2 if first_snapshot(recipe) else REQUESTS,
        provenance=provenance,
        retainedInputObjects=objects, files={k:dict(sha256=digest(v), bytes=len(v)) for k,v in data.items()})


def collect_archive(scope, build, attempt, root, origin, exchange, auth, read):
    from trading_desk.bounded_http import BoundedHTTPError
    recipe = recipe_for(scope, build)
    day = scope.data_dates[0]
    run = os.environ["GITHUB_RUN_ID"]
    bundle = root/"source-bundle"
    if bundle.exists():
        raise ValueError("archive_output_exists")

    def get(path, params, limit, expected):
        headers = auth if path.startswith("/api/v1/admin/") else {
            k:v for k,v in auth.items() if k.startswith("CF-")}
        reply = exchange.request("GET", origin+path, headers=headers, params=params,
            max_bytes=limit, chunk_size=65536, max_chunks=1+limit//65536, deadline_seconds=20)
        if reply.status == 429 or reply.status >= 500:
            raise BoundedHTTPError("request_unavailable")
        if reply.status != 200 or any(reply.headers.get(k) != v for k,v in expected.items()):
            raise ValueError("archive_response_invalid")
        return reply.content

    active = json.loads(get("/api/v2/releases/latest", {"slot":"dashboard"}, 65536,
        {"x-flow-release-id":recipe["activeReleaseId"]}))
    if active["asOf"] <= day or active["releaseId"] != recipe["activeReleaseId"]:
        raise ValueError("archive_not_historical")
    params = {"date": day}
    headers = {"x-flow-history-snapshot-sha256": recipe["snapshotSha256"], "x-flow-trade-date": day}
    if first_snapshot(recipe):
        params["expectedSnapshotSha256"] = headers["x-flow-snapshot-pin"] = recipe["snapshotSha256"]
    raw = get("/api/v1/admin/history-snapshot", params, 12_000_000, headers)
    m = recipe.get("manifest")
    views = [get("/api/v2/views/"+name, {"date":day,"slot":"dashboard"}, MAX_READ_MODEL_BYTES,
        {"x-flow-release-id":m["releaseId"],"x-flow-as-of":day}) for name in ("bootstrap","radar")] if m else []
    history = json.loads(get("/api/v2/market-history", {"asOf":day}, MAX_READ_MODEL_BYTES, {}))
    if history["asOf"] != day or any(r["trade_date"] > day for r in history["rows"]):
        raise ValueError("archive_history_date_invalid")
    if first_snapshot(recipe):
        if digest(raw) != recipe["snapshotSha256"]:
            raise ValueError("archive_identity_mismatch")
        base = json.loads(raw)
        verify_first_snapshot(recipe, day, base, history)
    else:
        base, history = restore_history(day, m["releaseId"], m, recipe["snapshotSha256"], raw, *views, history)
    if digest(encode(base)) != recipe["sourceSha256"]:
        raise ValueError("archive_source_changed")
    root.mkdir(parents=True, exist_ok=True)
    calls = 0
    def bounded(ref):
        nonlocal calls
        if datetime.now(timezone.utc) >= datetime.fromisoformat(scope.deadline):
            raise ValueError("archive_plan_expired")
        calls += 1
        if calls > MAX_INITIAL_ROLLING_ARCHIVE_READS or ref not in recipe["refs"]:
            raise ValueError("archive_read_scope")
        return read(ref)
    replay(base, recipe["calendar"], recipe["refs"], history, bounded, bundle)
    if calls != MAX_INITIAL_ROLLING_ARCHIVE_READS or datetime.now(timezone.utc) >= datetime.fromisoformat(scope.deadline):
        raise ValueError("archive_attempt_incomplete")
    (bundle/"previous-release.json").write_bytes(encode(active))
    (bundle/"stock-flow-history-status.json").write_bytes(encode({
        "schemaVersion":1, "status":"NOT_REQUIRED", "asOf":day}))
    evidence = evidence_for(scope, build, attempt, run, bundle)
    for dest in (root, bundle):
        (dest/"recovery-evidence.json").write_bytes(encode(evidence))
    return evidence


def verify_delivery(plan, source, expected_hash, attempt, build, run):
    from trading_desk.recovery_execution import validate_recovery_plan
    scope = validate_recovery_plan(plan, expected_plan_hash=expected_hash)
    if datetime.now(timezone.utc) >= datetime.fromisoformat(scope.deadline):
        raise ValueError("archive_plan_expired")
    actual = json.loads(read_bounded(source/"recovery-evidence.json", MAX_READ_MODEL_BYTES))
    binding = scope.budget_manifest.get("publishSource")
    if binding is not None:
        # Keep the collector identity immutable. Only the new publisher owns
        # the current lease; never project that attempt back onto old evidence.
        from dataclasses import replace
        budget = dict(scope.budget_manifest)
        del budget["publishSource"]
        commit = binding.get("producerCommit", "")
        previous = binding.get("expectedAttemptCount")
        if (binding.get("evidenceContract") != "flow-archive-publish-resume-v1"
                or binding.get("artifactName") != "market-data-recovery-source-" + run
                or type(previous) is not int or previous < 1 or attempt != previous + 1
                or binding.get("sourceRunId") != run
                or not re.fullmatch(r"[a-f0-9]{40}", commit)
                or binding.get("sourceFingerprint") != digest(encode(budget["archiveRollingSource"]))
                or not re.fullmatch(r"[a-f0-9]{64}", binding.get("previousPlanSha256", ""))
                or not binding.get("previousRecoveryId")
                or binding["previousRecoveryId"] == scope.recovery_id):
            raise ValueError("archive_resume_binding_invalid")
        scope = replace(scope, budget_manifest=budget, recovery_id=binding["previousRecoveryId"],
                        plan_hash=binding["previousPlanSha256"])
        build, attempt = digest(commit.encode()), previous
    if actual != evidence_for(scope, build, attempt, run, source):
        raise ValueError("archive_delivery_mismatch")
    if any((source/name).exists() for name in ("stock-flow-catalog.json", "stock-flow-history.json",
            "rolling-publication-status.json", "ordinary-source-evidence.json", "retained-source-evidence.json")):
        raise ValueError("archive_conflicting_delivery")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--active-release-id", help="Pin the newer dashboard when preparing a recipe")
    parser.add_argument("--producer-build-sha", help="SHA-256 of the exact main commit string")
    for arg in ("day", "release-id", "snapshot-sha256", "manifest-sha256"):
        parser.add_argument("--" + arg, required=True)
    for arg in ("manifest", "snapshot", "bootstrap", "radar", "market-history",
                "calendar", "refs", "archive", "output"):
        parser.add_argument("--" + arg, required=True, type=Path)
    args = parser.parse_args()
    if bool(args.active_release_id) != bool(args.producer_build_sha):
        parser.error("provide both active-release-id and producer-build-sha")
    manifest = json.loads(read_bounded(args.manifest, MAX_READ_MODEL_BYTES))
    if manifest["manifestSha256"] != args.manifest_sha256:
        raise ValueError("archive_manifest_mismatch")
    rows = json.loads(read_bounded(args.market_history, MAX_DAILY_CACHE_BYTES))["rows"]
    history = {"asOf": args.day, "rows": [r for r in rows if r["trade_date"] <= args.day]}
    base, history = restore_history(args.day, args.release_id, manifest, args.snapshot_sha256,
                   read_bounded(args.snapshot, MAX_DAILY_CACHE_BYTES),
                   read_bounded(args.bootstrap, MAX_READ_MODEL_BYTES),
                   read_bounded(args.radar, MAX_READ_MODEL_BYTES), history)
    calendar = json.loads(read_bounded(args.calendar, 65536))
    refs, missing = select_rolling_refs(calendar, args.day, json.loads(read_bounded(args.refs, MAX_READ_MODEL_BYTES)))
    if missing:
        raise ValueError("archive_incomplete")
    replay(base, calendar, refs, history,
           lambda r: read_bounded(args.archive / (r["sha256"] + ".csv"), MAX_SOURCE_BYTES),
           args.output)
    if args.active_release_id:
        from trading_desk.etf_rolling_refs import unpack_rolling_checkpoint
        wire = (args.output/"rolling-checkpoint.gz").read_bytes()
        checkpoint, _, _ = unpack_rolling_checkpoint(wire, digest(wire))
        # Resource allocation is supplied separately by the reviewed plan,
        # never inferred from this offline run.
        (args.output/"archive-recipe.json").write_bytes(encode(dict(
            contract=CONTRACT, manifest=manifest, activeReleaseId=args.active_release_id,
            producerBuildSha=args.producer_build_sha, sourceSha256=digest(encode(base)),
            snapshotSha256=args.snapshot_sha256, calendar=calendar, refs=refs,
            cacheSha256=checkpoint["cacheSha256"])))


if __name__ == "__main__":
    main()
