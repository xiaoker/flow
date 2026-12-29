import base64
import hashlib
import io
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import openpyxl
import pytest

from scripts import recover_szse_etf_history as history
from scripts.import_exact_source_bundle import validate_payload
from trading_desk.history_bundle import build_history_bundle
from trading_desk.release_qa import _expected_szse_historical_etf
from trading_desk.szse_bulk import evidence, read_day

DAY = "2026-09-14"
CODES = [str(159000 + i) for i in range(500)]


def files(unit="份", date=DAY, count=2, other="160119", shares=123456):
    meta = dict(catalogid="fund_jjgm", excel="xlsx", recordcount=count,
                cols={"current_size": "规模(万份)"},
                conditions=[dict(name=k, defaultValue=v) for k, v in
                            [("txtDm", ""), ("txtStart", DAY), ("txtEnd", DAY)]])
    data = [dict(fund_code=CODES[0], size_date=DAY, current_size="12.34", security_short_name="ETF")]
    book = openpyxl.Workbook()
    sheet = book.active
    sheet.title = "基金规模"
    sheet.append(["日期", "基金代码", "基金简称", f"基金规模({unit})"])
    sheet.append([date, CODES[0], "ETF", shares])
    sheet.append([DAY, other, "ETF联接LOF", 55])
    out = io.BytesIO()
    book.save(out)
    return json.dumps([dict(metadata=meta, data=data)]).encode(), out.getvalue()


@pytest.mark.parametrize("bad", [dict(unit="万份"), dict(date="2026-09-15"), dict(count=3),
                                 dict(other=CODES[0]), dict(shares=123500)])
def test_bad_bulk_never_substitutes_per_code(bad):
    with pytest.raises(ValueError):
        read_day(evidence(*files(**bad), CODES), DAY)


def test_single_day_bulk_and_offline_replay(tmp_path, monkeypatch):
    bodies = files()
    calls = []

    def transport(command, **kwargs):
        calls.append(command[-1])
        assert "txtDm=" in command and "txtStart=" + DAY in command
        Path(command[command.index("--output") + 1]).write_bytes(bodies[len(calls)-1])
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(history, "_require_bounded_curl", lambda: None)
    monkeypatch.setattr(history.subprocess, "run", transport)
    monkeypatch.setattr(history, "_load_code_overrides", lambda _: dict.fromkeys(CODES, {}))

    def run(name, *args):
        out = tmp_path / name
        monkeypatch.setattr(sys, "argv", ["recover", "--dates", DAY, "--output-root", str(out),
                                         "--max-requests", "2", "--min-interval", "0", *args])
        history.main()
        return json.loads((out / "manifest.json").read_bytes())

    result = run("online")
    assert result["requestCount"] == 2 and calls == [calls[0], calls[0].removesuffix("/data")]
    item = result["artifacts"][0]
    raw = Path(item["raw_path"]).read_bytes()
    assert _expected_szse_historical_etf(raw, DAY)["shares"].tolist() == [123456]
    bundle = build_history_bundle(snapshot={"asOf": DAY}, artifacts=[item], run_id="bulk-test",
                                  started_at=item["observed_at"], finished_at=item["observed_at"],
                                  workspace_root=tmp_path, sources_only=True)
    csv = bundle["history"]["artifacts"][0]["normalized"][0]

    def validate():
        body = json.dumps(bundle).encode()
        validate_payload(body, dict(payloadSha256=hashlib.sha256(body).hexdigest(), slots=[
            dict(source="szse", date=DAY, rows=1, rawSha256=item["sha256"], normalizedSha256=csv["sha256"])]))

    validate()
    changed = base64.b64decode(csv["contentBase64"]).replace(b"123456", b"123457")
    csv.update(contentBase64=base64.b64encode(changed).decode(), sha256=hashlib.sha256(changed).hexdigest())
    with pytest.raises(ValueError, match="bulk_rows_mismatch"):
        validate()
    paths = [tmp_path / str(i) for i in range(2)]
    for p, b in zip(paths, bodies):
        p.write_bytes(b)
    args = ["--bulk-files", *map(str, paths), "--bulk-host", calls[0].split("/")[2],
            "--bulk-observed-at", item["observed_at"], "--bulk-hashes",
            *(hashlib.sha256(b).hexdigest() for b in bodies)]
    replay = run("offline", *args)
    assert replay["requestCount"] == 0 and replay["artifacts"][0]["sha256"] == item["sha256"]
    paths[1].write_bytes(b"changed")
    with pytest.raises(ValueError, match="hash mismatch"):
        run("changed", *args)


@pytest.mark.parametrize("status,limit,allowed", [(404, 501, True), (404, 500, False), (429, 501, False)])
def test_fallback_respects_budget_and_access(monkeypatch, status, limit, allowed):
    monkeypatch.setattr(history, "_require_bounded_curl", lambda: None)
    monkeypatch.setattr(history.subprocess, "run", lambda *a, **kw: SimpleNamespace(
        returncode=22, stderr=f"curl: (22) The requested URL returned error: {status}"))
    budget = history.RequestBudget(limit, 0)
    args = SimpleNamespace(bulk_files=None)
    if allowed:
        assert history._bulk_day(args, budget, DAY, CODES) is None
    else:
        with pytest.raises((ConnectionError, RuntimeError)):
            history._bulk_day(args, budget, DAY, CODES)
    assert budget.request_count == 1
