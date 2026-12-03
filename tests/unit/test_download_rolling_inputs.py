import hashlib
import io
import json
import zipfile

import pytest

from scripts.download_rolling_inputs import FILES, unpack


@pytest.mark.parametrize("fault", [None, "missing", "duplicate", "traversal", "hash", "pending", "corrupt"])
def test_retained_rolling_archive_extracts_only_exact_bound_inputs(fault):
    values = {
        "snapshot": json.dumps({"asOf": "2026-12-01", "publication": {
            "status": "pending" if fault == "pending" else "confirmed"}}).encode(),
        "manifest": b'{"artifacts":[]}', "history_bundle": b'{"version":1}',
    }
    binding = {"contractVersion": "flow-retained-rolling-input-v1", "asOf": "2026-12-01",
        **{key: hashlib.sha256(values[field]).hexdigest() for key, field in (
            ("snapshotSha256", "snapshot"), ("manifestSha256", "manifest"),
            ("historyBundleSha256", "history_bundle"))}}
    if fault == "hash":
        binding["manifestSha256"] = "0" * 64
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, (field, _) in FILES.items():
            if fault == "missing" and field == "manifest":
                continue
            archive.writestr(name, values[field])
        archive.writestr("unrelated/ignored.json", b"not an input")
        if fault == "duplicate":
            with pytest.warns(UserWarning, match="Duplicate name"):
                archive.writestr("dashboard-snapshot.json", values["snapshot"])
        if fault == "traversal":
            archive.writestr("../escape", b"unsafe")
    raw = b"not a zip" if fault == "corrupt" else stream.getvalue()
    if fault is None:
        assert unpack(raw, binding) == values
    else:
        with pytest.raises((ValueError, zipfile.BadZipFile)):
            unpack(raw, binding)


def test_retained_archive_rejects_declared_expanded_size_before_read(monkeypatch):
    from scripts import download_rolling_inputs as entry
    monkeypatch.setitem(entry.FILES, "dashboard-snapshot.json", ("snapshot", 1))
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        archive.writestr("dashboard-snapshot.json", b"too large")
    with pytest.raises(ValueError, match="expanded_limit"):
        unpack(stream.getvalue(), {})


@pytest.mark.parametrize("host", ["fixture.blob.core.windows.net", "evil.example"])
def test_downloader_uses_real_bounded_transport_without_forwarding_auth(tmp_path, monkeypatch, host):
    import sys
    from scripts import download_rolling_inputs as entry
    binding = tmp_path / "binding.json"
    binding.write_text("{}")
    calls = []
    class Reply:
        def __init__(self, status, body, headers=None):
            self.status_code, self.body, self.headers = status, body, headers or {}
        def iter_content(self, chunk_size):
            yield self.body
        def close(self):
            pass
    class Session:
        def request(self, method, url, **kw):
            calls.append((method, url, kw))
            assert method == "GET" and kw["allow_redirects"] is False
            if url.endswith("/artifacts/17"):
                return Reply(200, json.dumps({"id": 17, "expired": False,
                    "workflow_run": {"id": 9}, "name": "market-data-9", "size_in_bytes": 100}).encode())
            if url.endswith("/zip"):
                return Reply(302, b"", {"Location": "https://" + host + "/source"})
            assert kw["headers"] == {}
            return Reply(200, b"fixture")
        def close(self):
            pass
    monkeypatch.setattr(entry, "build_session", lambda _: Session())
    monkeypatch.setenv("GH_TOKEN", "fixture-token")
    monkeypatch.setattr(sys, "argv", ["download", "--run-id", "9", "--artifact-id", "17",
        "--binding", str(binding), "--output", str(tmp_path / "source")])
    monkeypatch.setattr(entry, "unpack", lambda raw, binding: {"snapshot": b"{}", "manifest": b"{}", "history_bundle": b"{}"})
    if host == "evil.example":
        with pytest.raises(ValueError, match="origin_invalid"):
            entry.main()
        assert len(calls) == 2 and not (tmp_path / "source").exists()
    else:
        entry.main()
        assert len(calls) == 3
        assert all(c[2]["headers"] == {"Authorization": "Bearer fixture-token"} for c in calls[:2])
        assert (tmp_path / "source/history-bundle.json").read_bytes() == b"{}"
