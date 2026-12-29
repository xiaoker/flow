"""Opt-in exact source staging. No finalization, activation or source fetches."""
import argparse
import base64
import csv
import hashlib
import io
import json
import os
import re
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, HTTPRedirectHandler

from trading_desk.raw_wire import decode_raw_wire

BASE = "https://flow.xiaoker.com/api/v1/admin"
STAGING = "https://21004860faeebc5fa4f297679796ee00.r2.cloudflarestorage.com/flow/operator-staging/"
SHA = re.compile(r"[a-f0-9]{64}")


def canonical_hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate_manifest(value, *, now=None):
    now = now or datetime.now(timezone.utc)
    if (not isinstance(value, dict) or set(value) != {"contract", "payloadSha256", "expiresAt", "slots"}
            or value["contract"] != "flow-exact-source-staging-v1"
            or not isinstance(value["payloadSha256"], str) or not SHA.fullmatch(value["payloadSha256"])
            or not isinstance(value["slots"], list) or not 1 <= len(value["slots"]) <= 4):
        raise ValueError("exact_source_manifest_invalid")
    expiry = datetime.fromisoformat(value["expiresAt"].replace("Z", "+00:00"))
    if expiry.tzinfo is None or not 0 < (expiry-now).total_seconds() <= 86400:
        raise ValueError("exact_source_manifest_expired_or_unbounded")
    seen = set()
    for slot in value["slots"]:
        if (not isinstance(slot, dict) or set(slot) != {"source", "date", "rawSha256", "normalizedSha256", "rows"}
                or slot["source"] not in {"sse", "szse"}
                or type(slot["rows"]) is not int or not 1 <= slot["rows"] <= 10000
                or any(not isinstance(slot[k], str) or not SHA.fullmatch(slot[k]) for k in ("rawSha256", "normalizedSha256"))):
            raise ValueError("exact_source_slot_invalid")
        day = date.fromisoformat(slot["date"])
        if day.isoformat() != slot["date"] or day > now.date() or (slot["source"], slot["date"]) in seen:
            raise ValueError("exact_source_slot_date_or_duplicate")
        seen.add((slot["source"], slot["date"]))
    return canonical_hash(value)


def validate_payload(raw, manifest):
    if len(raw) > 2_000_000 or hashlib.sha256(raw).hexdigest() != manifest["payloadSha256"]:
        raise ValueError("exact_source_payload_hash_or_limit")
    value = json.loads(raw)
    if not isinstance(value, dict) or set(value) != {"version", "history"} or value["version"] != 1:
        raise ValueError("exact_source_payload_contract")
    history = value["history"]
    allowed = {"runId", "startedAt", "finishedAt", "retentionDays", "asOf", "artifacts", "finalize"}
    if (not isinstance(history, dict) or set(history) - allowed or history.get("finalize") is not False
            or history.get("asOf") != max(s["date"] for s in manifest["slots"])
            or not isinstance(history.get("artifacts"), list)
            or len(history["artifacts"]) != len(manifest["slots"])):
        raise ValueError("exact_source_must_be_nonfinal_sources_only")
    expected = {(s["source"], s["date"]): s for s in manifest["slots"]}
    for artifact in history["artifacts"]:
        key = (artifact.get("sourceId"), artifact.get("requestedDate"))
        slot = expected.pop(key, None)
        if (slot is None or artifact.get("dataset") != "etf_scale" or artifact.get("sha256") != slot["rawSha256"]
                or artifact.get("tradeDates") != [slot["date"]]
                or artifact.get("releaseId") != f'etf_scale:{slot["source"]}:{slot["date"]}:{slot["rawSha256"][:16]}'
                or not isinstance(artifact.get("normalized"), list) or len(artifact["normalized"]) != 1):
            raise ValueError("exact_source_artifact_identity")
        source = decode_raw_wire(artifact["rawWire"]) if "rawWire" in artifact else base64.b64decode(artifact["rawContentBase64"], validate=True)
        normalized = artifact["normalized"][0]
        body = base64.b64decode(normalized["contentBase64"], validate=True)
        if (len(source) > 4_000_000 or hashlib.sha256(source).hexdigest() != slot["rawSha256"]
                or len(body) > 2_000_000 or hashlib.sha256(body).hexdigest() != slot["normalizedSha256"]
                or normalized.get("sha256") != slot["normalizedSha256"] or normalized.get("name") != "data"
                or normalized.get("format") != "csv" or normalized.get("rowCount") != slot["rows"]
                or normalized.get("tradeDates") != [slot["date"]]):
            raise ValueError("exact_source_bytes_mismatch")
        rows = list(csv.DictReader(io.StringIO(body.decode("utf-8"))))
        if (len(rows) != slot["rows"] or any(r.get("trade_date") != slot["date"] or r.get("market") != slot["source"].upper() for r in rows)
                or len({r.get("instrument_code") for r in rows}) != len(rows)):
            raise ValueError("exact_source_rows_mismatch")
        if slot["source"] == "szse" and source.lstrip().startswith(b"{"):
            payload = json.loads(source)
            if isinstance(payload, dict) and "bulk" in payload:
                from trading_desk.szse_bulk import verified_rows
                expected = verified_rows(payload, slot["date"])
                if (artifact.get("dateBasis") != "source_historical_scale_size_date"
                        or artifact.get("sourceUrl") != payload["endpoint"] or len(expected) != len(rows)
                        or artifact.get("observedAt") != payload.get("retrievedAt")
                        or any(row.get("observed_at") != artifact["observedAt"] for row in rows)
                        or any(row.get("source_id") != "szse" or row.get("nav") or row.get("nav_date")
                               or row.get("date_basis") != artifact["dateBasis"]
                               or any(row.get(k) != str(v) for k, v in ref.items() if k != "nav")
                               for row, ref in zip(rows, expected))):
                    raise ValueError("exact_source_bulk_rows_mismatch")
    return value


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        raise ValueError("exact_source_redirect_refused")


def read_once(url, headers, *, data=None, limit=65536):
    request = Request(url, data=data, headers={**headers, "User-Agent": "flow-exact-source-staging/1.0"})
    try:
        with build_opener(NoRedirect()).open(request, timeout=30) as response:
            raw = response.read(limit+1)
            if response.status != 200 or len(raw) > limit:
                raise ValueError("exact_source_http_or_size")
            return raw, response.headers
    except HTTPError as error:
        error.close()
        raise ValueError("exact_source_http_rejected") from None


def execute(manifest, raw, *, confirm, headers, report_path, read=read_once):
    digest = validate_manifest(manifest)
    bundle = validate_payload(raw, manifest)
    if confirm and confirm != digest:
        raise ValueError("exact_source_confirmation_mismatch")
    report = {"manifestSha256": digest, "payloadSha256": manifest["payloadSha256"], "status": "PREFLIGHT", "slots": []}
    if report_path.exists():
        raise ValueError("exact_source_report_exists_no_rerun")
    report_path.write_text(json.dumps(report))
    if not confirm:
        return report
    if set(headers) != {"Authorization", "CF-Access-Client-Id", "CF-Access-Client-Secret", "Content-Type"} or any(not v or any(c in v for c in "\r\n") for v in headers.values()):
        raise ValueError("exact_source_auth_missing")
    history = bundle["history"]
    common = {k:v for k,v in history.items() if k != "artifacts"}
    ids = [a["releaseId"] for a in history["artifacts"]]
    for artifact in history["artifacts"]:
        # Match by identity, not operator list order.
        slot = next(s for s in manifest["slots"] if s["source"] == artifact["sourceId"] and s["date"] == artifact["requestedDate"])
        entry = {"source": slot["source"], "date": slot["date"], "status": "UNKNOWN"}
        report["slots"].append(entry); report["status"] = "UNKNOWN"
        report_path.write_text(json.dumps(report))
        payload = {"version": 1, "history": {**common, "artifacts": [artifact], "expectedArtifacts": ids, "finalize": False}}
        reply, _ = read(BASE+"/history-import", headers, data=json.dumps(payload, separators=(",", ":")).encode())
        receipt = json.loads(reply)
        if receipt.get("status") != "chunk_archived" or receipt.get("asOf") != history["asOf"] or receipt.get("artifacts") != 1:
            raise ValueError("exact_source_receipt_invalid_outcome_unknown")
        entry["status"] = "ACKNOWLEDGED"
        report_path.write_text(json.dumps(report))
        query = urlencode({"source":slot["source"], "dataset":"etf_scale", "date":slot["date"], "file":"data", "indexed":"1"})
        body, metadata = read(BASE+"/history-artifact?"+query, headers, limit=2_000_000)
        if metadata.get("x-flow-trade-date") != slot["date"] or hashlib.sha256(body).hexdigest() != slot["normalizedSha256"]:
            raise ValueError("exact_source_readback_mismatch")
        entry["status"] = "VERIFIED"; report_path.write_text(json.dumps(report))
    report["status"] = "VERIFIED"; report_path.write_text(json.dumps(report))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    stage = "preflight"
    try:
        encoded = os.environ.get("EXACT_SOURCE_MANIFEST", "")
        if len(encoded.encode()) > 16384:
            raise ValueError("exact_source_manifest_limit")
        manifest = json.loads(encoded); digest = validate_manifest(manifest)
        if os.environ.get("VERIFY_ONLY") == "true":
            raise ValueError("exact_source_verify_only_conflict")
        confirm = os.environ.get("CONFIRM", "")
        if confirm and confirm != digest:
            raise ValueError("exact_source_confirmation_mismatch")
        url = os.environ.get("STAGING_GET_URL", "")
        prefix = STAGING+"exact-source-"+manifest["payloadSha256"]+".json?"
        if not url.startswith(prefix) or not re.fullmatch(r"X-Amz-Algorithm=AWS4-HMAC-SHA256&[A-Za-z0-9%&=._~-]+", url[len(prefix):]):
            raise ValueError("exact_source_staging_url_invalid")
        stage = "staging_read"
        raw, _ = read_once(url, {}, limit=2_000_000)
        headers = {"Authorization": "Bearer "+os.environ.get("INGEST", ""), "CF-Access-Client-Id":os.environ.get("ACCESS_ID", ""),
                   "CF-Access-Client-Secret":os.environ.get("ACCESS_SECRET", ""), "Content-Type":"application/json"}
        if confirm and not os.environ.get("INGEST"):
            raise ValueError("exact_source_auth_missing")
        stage = "apply" if confirm else "preflight"
        result = execute(manifest, raw, confirm=confirm, headers=headers, report_path=args.output)
        print(json.dumps(result, sort_keys=True))
    except Exception as error:
        code = str(error) if isinstance(error, ValueError) and re.fullmatch(r"exact_source_[a-z_]+", str(error)) else "exact_source_failed"
        print(json.dumps({"status":"FAILED", "stage":stage, "code":code, "writeOutcome":"UNKNOWN" if stage == "apply" else "NOT_ATTEMPTED"}))
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
