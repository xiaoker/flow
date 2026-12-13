"""Run only the local, pre-registration validation step, never the network steps."""
import base64
import gzip
import hashlib
import json
import os
from pathlib import Path
import subprocess
import textwrap


def validate(tmp_path, wire, approved):
    workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/register-recovery-plan.yml").read_text()
    step = workflow.split("id: validate", 1)[1].split("run: |", 1)[1].split("\n      - uses:", 1)[0]
    return subprocess.run(["bash", "-c", textwrap.dedent(step)], capture_output=True, timeout=10,
        env=dict(PATH=os.environ["PATH"], RUNNER_TEMP=str(tmp_path), GITHUB_OUTPUT=str(tmp_path/"outputs"),
                 FLOW_INGEST_API_KEY="fixture", FLOW_CF_ACCESS_CLIENT_ID="fixture",
                 FLOW_CF_ACCESS_CLIENT_SECRET="fixture", PLAN_BASE64=wire, CONFIRM_PLAN_HASH=approved,
                 EXPECTED_ATTEMPT_COUNT="1", EXPECTED_UPDATED_AT="fixture", PREVIOUS_STATE_BASE64="e30=",
                 REASON_CODE="fixture", APPROVAL_REFERENCE="fixture", AUTHORIZED_AT="fixture",
                 EXPIRES_AT="fixture", SUPERSEDES_RECOVERY_ID=""))


def test_registration_wire(tmp_path):
    def b64(data):
        return base64.b64encode(data).decode()

    for size in (0, 69000, 300000):
        plan = dict(runKey="daily-market-data:2026-11-05:reconcile:v1", recoveryId="archive")
        approved = hashlib.sha256(json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        raw = json.dumps(dict(plan, planHash=approved)).encode().ljust(size)
        wire = "gzip-v1:" + b64(gzip.compress(raw)) if size else b64(raw)
        result = validate(tmp_path, wire, approved)
        assert result.returncode == 0, result.stderr
        payload = json.loads((tmp_path/"recovery-plan-registration/register.json").read_bytes())
        assert payload["planJson"].encode() == raw
        assert payload["scopeSha256"] == hashlib.sha256(raw).hexdigest()
    gz = gzip.compress(raw)
    for bad in (gz[:-1], gz + gz, gz + b"x", gzip.compress(raw+b" "), b"not gzip"):
        assert validate(tmp_path, "gzip-v1:"+b64(bad), approved).returncode != 0
    assert validate(tmp_path, wire, "0"*64).returncode != 0
    assert validate(tmp_path, "gzip-v1:@@", approved).returncode != 0
