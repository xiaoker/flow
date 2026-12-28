"""Exercise pre-registration steps locally without contacting production."""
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


def test_live_gate_before_admission(tmp_path):
    workflow = (Path(__file__).resolve().parents[2] / ".github/workflows/register-recovery-plan.yml").read_text()
    gate = workflow.split("- name: Verify live recovery gate", 1)[1]
    assert gate.index("Check approved account headroom") < gate.index("Register plan through")
    step = textwrap.dedent(gate.split("run: |", 1)[1].split("\n      - name:", 1)[0])
    stub = """
    sleep() { :; }
    curl() {
      [[ "$*" == *"--request GET "* && "$*" != *POST* ]] || return 90
      echo call >> "$WORK_DIR/calls"
      if [[ "$MODE" == delayed && "$attempt" == 2 ]]; then
        echo '{"error":"invalid_recovery_id"}' > "$WORK_DIR/gate.json"
        echo 422
      else
        echo "$BODY" > "$WORK_DIR/gate.json"
        echo "$CODE"
      fi
    }
    """
    for code, error, count, success in [
        ("422", "invalid_recovery_id", 1, True), ("delayed", "pipeline_recovery_disabled", 2, True),
        ("404", "pipeline_recovery_disabled", 3, False), ("404", "recovery_not_found", 1, False),
        ("401", "unauthorized", 1, False), ("422", "other", 1, False),
        ("200", "invalid_recovery_id", 1, False), ("422", None, 1, False),
    ]:
        calls = tmp_path / "calls"
        calls.write_text("")
        result = subprocess.run(["bash", "-c", stub + step], timeout=5, capture_output=True,
            env=dict(PATH=os.environ["PATH"], FLOW_PUBLIC_URL="https://fixture.invalid",
                     FLOW_INGEST_API_KEY="fixture", FLOW_CF_ACCESS_CLIENT_ID="fixture",
                     FLOW_CF_ACCESS_CLIENT_SECRET="fixture", WORK_DIR=str(tmp_path), MODE=code,
                     CODE="404" if code == "delayed" else code,
                     BODY=json.dumps({"error": error}) if error else "<html>"))
        assert (result.returncode == 0) == success, result.stderr
        assert len(calls.read_text().splitlines()) == count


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
