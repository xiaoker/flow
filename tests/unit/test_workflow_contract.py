from pathlib import Path
import os
import subprocess
import sys
import json
import textwrap
import pytest


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = REPOSITORY_ROOT / ".github/workflows"


def test_retained_rolling_cli_starts_without_repository_root_on_pythonpath(tmp_path):
    # Publisher installs the src-layout package, then invokes this file directly.
    # A test runner's src:. path must not hide a missing sibling-scripts import.
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(REPOSITORY_ROOT / "src")
    for name in ("FLOW_INGEST_API_KEY", "FLOW_CF_ACCESS_CLIENT_ID", "FLOW_CF_ACCESS_CLIENT_SECRET"):
        environment.pop(name, None)
    result = subprocess.run(
        [sys.executable, str(REPOSITORY_ROOT / "scripts/prepare_rolling_etf_publication.py"), "--help"],
        cwd=tmp_path, env=environment, capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "--recovery-plan" in result.stdout
    assert "--bootstrap" in result.stdout


@pytest.mark.parametrize("kind,expected", [
    ("ordinary", "ordinary-source-evidence.json"),
    ("retained", "retained-source-evidence.json"),
    ("legacy", "recovery-evidence.json"),
])
def test_publish_terminal_selects_the_plan_bound_source_evidence(tmp_path, kind, expected):
    workflow = (WORKFLOWS / "market-data-publish.yml").read_text()
    terminal = workflow.split("      - name: Mark pipeline window terminal status\n", 1)[1]
    start = 'SOURCE_EVIDENCE=".collection-source/recovery-evidence.json"'
    selector = start + terminal.split(start, 1)[1].split('SOURCE_FINGERPRINT=', 1)[0]
    budget = {}
    if kind == "ordinary":
        budget["publishSource"] = {"evidenceContract": "flow-ordinary-source-reuse-v1"}
    if kind == "retained":
        budget["rollingPreparation"] = {}
    (tmp_path / "recovery-execution.json").write_text(json.dumps({"budgetManifest": budget}))
    result = subprocess.run(["bash", "-eu", "-c", textwrap.dedent(selector) + '\nprintf "%s" "$SOURCE_EVIDENCE"'],
        cwd=tmp_path, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert result.stdout == ".collection-source/" + expected
    # Selection never removes the existing hash format rejection.
    assert '[[ ! "$SOURCE_FINGERPRINT" =~ ^[0-9a-f]{64}$ ]]' in terminal


def _rolling_prepare_shell():
    workflow = (WORKFLOWS / "pipeline-executor-candidate.yml").read_text()
    block = workflow.split("      - name: Prepare retained rolling proof without execution authority\n", 1)[1].split("      - name:", 1)[0]
    return workflow, block, textwrap.dedent(block.split("        run: |\n", 1)[1])


def test_readonly_rolling_mode_is_isolated_from_executor_and_authority():
    workflow, block, script = _rolling_prepare_shell()
    assert "inputs.execution_mode == 'rolling-prepare'" in block
    executor = workflow.split("      - name: Run the shared candidate executor", 1)[1]
    assert "inputs.execution_mode != 'rolling-prepare'" in executor.split("shell:", 1)[0]
    assert "--input-bindings" in script and "--bootstrap" in script
    assert ".archiveReadRequests <= 44" in script
    assert ".responseBytes <= 32000000" in script
    assert ".d1RowsWritten == 0" in script
    assert "--recovery-plan" not in script
    for forbidden in ("workflow run", "dispatches", "pipeline_preparation", "--run-candidate", "history-import", "active-release"):
        assert forbidden not in script
    assert subprocess.run(["bash", "-n"], input=script, text=True, capture_output=True).returncode == 0


@pytest.mark.parametrize("run_id", ["", "../1", "1;touch BAD", "$(touch BAD)", "1\n2", "1234567890123"])
def test_readonly_rolling_rejects_unsafe_run_before_network(tmp_path, run_id):
    _, _, script = _rolling_prepare_shell()
    stub = 'gh() { touch NETWORK; return 99; }; export -f gh\n'
    result = subprocess.run(["bash", "-c", stub + script], cwd=tmp_path,
        env={**os.environ, "SOURCE_RUN_ID": run_id, "RUNNER_TEMP": str(tmp_path), "INPUT_BINDINGS": "{}"},
        text=True, capture_output=True, timeout=5)
    assert result.returncode != 0
    assert not (tmp_path / "NETWORK").exists()
    assert not (tmp_path / "BAD").exists()


@pytest.mark.parametrize("mode", ["ordinary", "recovery_dashboard", "recovery_full", "unknown", "bad_report"])
def test_publisher_actual_build_shell_isolates_only_typed_pressure_block(tmp_path, mode):
    workflow = (WORKFLOWS / "market-data-publish.yml").read_text()
    step = workflow.split("      - name: Build immutable read-model candidates offline\n", 1)[1].split(
        "      - name: Check dashboard capability contract", 1)[0]
    script = textwrap.dedent(step.split("        run: |\n", 1)[1]).replace(
        "${{ needs.publish_window_gate.outputs.gate_enabled }}", "true")
    snapshot = {"asOf": "2026-11-26", "publication": {"status": "confirmed"}}
    for name, payload in (("dashboard-snapshot.json", snapshot), ("market-history.json", {}), ("stock-flow-catalog.json", {}),
                          ("stock-flow-history.json", {})):
        (tmp_path / name).write_text(json.dumps(payload))
    stages = ["dashboard", "publish"] if mode == "recovery_dashboard" else ["etf_penetration", "publish"]
    (tmp_path / "recovery-execution.json").write_text(json.dumps({"requiredStages": stages}))
    report = {"schemaVersion": 1, "scope": "etf_penetration", "status": "BLOCKED_QUALITY",
              "errorCode": "read_model_coverage_pressure_availableDateCount_regressed", "asOf": "2026-11-26",
              "availableDateCount": 20, "previousAvailableDateCount": 21}
    if mode == "bad_report":
        report["asOf"] = "2026-11-25"
    # Stub only external script boundaries; execute the real branching shell.
    # Actual builder/candidate behavior is tested separately with real inputs.
    (tmp_path / "fixture-report.json").write_text(json.dumps(report))
    stub = r'''python() {
      printf '%s\n' "$*" >> calls.txt
      case "$1" in
        scripts/verify_stock_flow_bundle.py) printf '%s\n' '{"valid":true,"status":"READY"}' ;;
        scripts/build_stock_pressure_state.py) : ;;
        scripts/build_read_models.py)
          if [[ " $* " == *" --output-dir read-models-full "* ]]; then
            if [[ "$FIXTURE_MODE" == "unknown" ]]; then return 7; fi
            command cp fixture-report.json penetration-build-status.json
            return 42
          fi
          mkdir -p read-models-dashboard
          printf '%s\n' '{"slot":"dashboard"}' > read-models-dashboard/manifest.json ;;
        scripts/report_read_model_sizes.py) printf '{}\n' > artifact-size-report.json ;;
        *) return 99 ;;
      esac
    }
    '''
    env = {**os.environ, "INPUT_RECOVERY_ID": "fixture" if mode.startswith("recovery") else "",
           "INPUT_TARGET_DATE": "2026-11-26", "PRODUCER_BUILD_SHA": "a" * 40,
           "GITHUB_OUTPUT": str(tmp_path / "outputs.txt"), "FIXTURE_MODE": mode}
    result = subprocess.run(["bash", "-c", stub + script], cwd=tmp_path, env=env,
                            capture_output=True, text=True, timeout=10)
    output = (tmp_path / "outputs.txt").read_text() if (tmp_path / "outputs.txt").exists() else ""
    if mode in {"ordinary", "recovery_dashboard"}:
        assert result.returncode == 0, result.stderr
        assert (tmp_path / "read-models-dashboard/manifest.json").is_file()
        assert not (tmp_path / "read-models-penetration").exists()
        assert "penetration_status=" + ("NOT_REQUIRED" if mode == "recovery_dashboard" else "BLOCKED_QUALITY") in output
        if mode == "recovery_dashboard":
            assert "--output-dir read-models-full" not in (tmp_path / "calls.txt").read_text()
    else:
        assert result.returncode != 0
        assert not (tmp_path / "read-models-dashboard").exists()
        assert "ready=true" not in output


def test_publisher_terminal_preserves_partial_block_instead_of_completed(tmp_path):
    import re
    workflow = (WORKFLOWS / "market-data-publish.yml").read_text()
    step = workflow.split("      - name: Mark pipeline window terminal status\n", 1)[1].split(
        "      - name: Preserve publish evidence", 1)[0]
    script = textwrap.dedent(step.split("        run: |\n", 1)[1])
    values = {"steps.build_models.outputs.penetration_status": "BLOCKED_QUALITY",
              "job.status": "success", "github.run_id": "fixture"}
    script = re.sub(r"\$\{\{\s*(.*?)\s*\}\}", lambda match: values[match[1]], script)
    for name, value in (("dashboard-snapshot.json", {"asOf": "2026-11-26", "publication": {"status": "confirmed"}}),
                        ("stock-flow-history-status.json", {"status": "READY"}),
                        ("stock-flow-gate.json", {"valid": True}),
                        ("penetration-build-status.json", {"status": "BLOCKED_QUALITY", "errorCode":
                            "read_model_coverage_pressure_availableDateCount_regressed"})):
        (tmp_path / name).write_text(json.dumps(value))
    env = {**os.environ, "INPUT_RECOVERY_ID": "", "INPUT_TARGET_DATE": "2026-11-26",
           "INPUT_RUN_KEY": "daily-market-data:2026-11-27:reconcile:v1", "INPUT_LEASE_OWNER": "fixture",
           "FLOW_INGEST_API_KEY": "fixture", "FLOW_CF_ACCESS_CLIENT_ID": "fixture",
           "FLOW_CF_ACCESS_CLIENT_SECRET": "fixture", "FLOW_PIPELINE_WINDOW_URL": "https://offline.invalid"}
    # Prevent remote mutation; inspect the payload the real shell would submit.
    result = subprocess.run(["bash", "-c", "curl() { :; };\n" + script], cwd=tmp_path, env=env,
                            capture_output=True, text=True, timeout=10)
    assert result.returncode != 0
    payload = json.loads((tmp_path / "pipeline-window-terminal.json").read_text())
    assert payload["status"] == "BLOCKED_QUALITY"
    assert payload["errorCode"] == "read_model_coverage_pressure_availableDateCount_regressed"
    assert payload["completionAsOf"] is None and payload["publicationStatus"] is None
LEGACY_WORKFLOW = WORKFLOWS / "daily-data.yml"
COLLECT_WORKFLOW = WORKFLOWS / "market-data-collect.yml"
PUBLISH_WORKFLOW = WORKFLOWS / "market-data-publish.yml"
WATCHDOG_WORKFLOW = WORKFLOWS / "market-data-watchdog.yml"
PCF_WORKFLOW = WORKFLOWS / "pcf-v2-capture.yml"
CI_WORKFLOW = WORKFLOWS / "ci.yml"


def test_retained_renewal_shell_enforces_identity_measurements_and_combined_budget(tmp_path):
    workflow = PUBLISH_WORKFLOW.read_text()
    block = workflow.split("      - name: Renew recovery lease after retained preparation\n", 1)[1]
    script = textwrap.dedent(block.split("        run: |\n", 1)[1].split("\n      - name:", 1)[0])
    resources = dict(d1RowsRead=50, d1RowsWritten=5, workerRequests=47,
                     r2Bytes=0, r2ClassA=2, r2ClassB=100)
    prepared = dict(d1RowsRead=44, d1RowsWritten=0, workerRequests=45,
                    r2Bytes=0, r2ClassA=0, r2ClassB=44)
    (tmp_path / "recovery-execution.json").write_text(json.dumps({"budgetManifest": {
        "rollingPreparation": {"resourcesUpperBound": resources}}}))
    (tmp_path / "rolling-preparation.json").write_text(json.dumps(prepared))
    (tmp_path / "pipeline-recovery-publish-running.json").write_text("{}")
    env = {**os.environ, "INPUT_LEASE_OWNER": "owner", "INPUT_RECOVERY_ATTEMPT_COUNT": "1",
           "INPUT_RUN_KEY": "run", "INPUT_RECOVERY_ID": "recovery", "FLOW_INGEST_API_KEY": "fixture",
           "FLOW_CF_ACCESS_CLIENT_ID": "fixture", "FLOW_CF_ACCESS_CLIENT_SECRET": "fixture",
           "FLOW_PIPELINE_WINDOW_URL": "https://invalid.example.test", "FIXTURE_RESPONSE": str(tmp_path / "response.json")}
    for fault in (None, "owner", "count", "budget", "http"):
        response = dict(status="RUNNING", leaseOwner="owner", attemptCount=1,
                        runKey="run", recoveryId="recovery", leaseExpiresAt="2099-01-01T00:00:00.000Z",
                        rowsRead=1, rowsWritten=1)
        if fault == "owner": response["leaseOwner"] = "other"
        if fault == "count": response["rowsRead"] = None
        if fault == "budget": response["rowsRead"] = 100
        (tmp_path / "response.json").write_text(json.dumps(response))
        output = tmp_path / "retained-preparation-renewal-metrics.json"
        output.unlink(missing_ok=True)
        fake = "curl() { return 22; };\n" if fault == "http" else 'curl() { cp "$FIXTURE_RESPONSE" retained-preparation-renewal.json; };\n'
        result = subprocess.run(["bash", "-c", fake + script], cwd=tmp_path, env=env,
                                capture_output=True, text=True, timeout=10)
        assert (result.returncode == 0) == (fault is None), (fault, result.stderr)
        if fault is None:
            assert json.loads(output.read_text())["workerRequests"] == 1


def test_independent_rolling_preparation_is_after_identity_and_before_build():
    text = PUBLISH_WORKFLOW.read_text()
    start = text.index("- name: Prepare explicitly approved retained rolling proof")
    end = text.index("- name: Build immutable read-model candidates offline", start)
    assert text.index("- name: Verify source artifact identity") < start
    assert text.index("- name: Materialize source files") < start
    block = text[start:end]
    assert "inputs.recovery_id != '' && inputs.resume_existing_source" in block
    assert 'has("rollingPreparation")' in block
    assert "--recovery-plan recovery-execution.json --bootstrap" in block
    assert ".collection-source/reports/phase0/latest-manifest.json" in block
    assert "cmp -s rolling-prepared/dashboard-snapshot.json dashboard-snapshot.json" in block
    assert '.status == "READY"' in block
    assert "continue-on-error" not in block
    assert "/claim" not in block and "market-data-collect" not in block


def test_rolling_production_bundle_is_verified_and_bound_only_after_activation():
    collect, publish = COLLECT_WORKFLOW.read_text(), PUBLISH_WORKFLOW.read_text()
    for name in ("rolling-publication-input.json", "rolling-checkpoint.gz", "rolling-calendar.json"):
        assert name in collect[collect.index("- name: Upload immutable collection source bundle"):]
        assert name in publish[publish.index("- name: Materialize source files"):]
    build = publish.index("--rolling-input rolling-publication-input.json")
    activate = publish.index("python scripts/activate_read_models.py", build)
    binding = publish.index("- name: Bind checkpoint only after native latest dashboard activation")
    assert build < activate < binding
    block = publish[binding:publish.index("- name: Check and stage ETF penetration candidate", binding)]
    assert "inputs.recovery_id == ''" in block and "continue-on-error: true" in block
    assert "--attempt-count" in block and "--lease-owner" in block
    assert "Incomplete rolling source bundle; refusing an unverified fallback." in publish
    assert "Native rolling publication requires the verified pipeline lease gate." in publish
    assert "--rolling-unavailable-status rolling-publication-status.json" in publish
    preparation = collect[collect.index("- name: Prepare rolling proof from the active published checkpoint"):
        collect.index("- name: Verify immutable collection source bundle")]
    assert "vars.FLOW_ROLLING_PERIODS_ENABLED == '1'" in preparation
    assert "needs.pipeline_window_gate.outputs.window_name == 'reconcile'" in preparation
    condition = preparation.split("if: ", 1)[1].splitlines()[0]
    assert "window_name" not in condition and "inputs.recovery_id == ''" in condition
    assert "steps.collection.outputs.pending != 'true'" in condition
    assert "steps.collection.outputs.phase0_gate != 'blocked'" in condition
    assert "ALLOW_COLD_START: ${{ needs.pipeline_window_gate.outputs.window_name == 'reconcile' }}" in preparation
    assert preparation.index('"$ALLOW_COLD_START" == "true"') < preparation.index('BOOTSTRAP_ARGS+=(--bootstrap)')
    assert "continue-on-error" not in preparation
    assert "cmp -s rolling-prepared/dashboard-snapshot.json dashboard-snapshot.json" in preparation
    gate = collect[collect.index("- name: Claim or skip pipeline window"):collect.index("  recovery_execution_contract:")]
    assert "Rolling publication requires the leased delegated Publisher" in gate
    assert gate.index("Rolling publication requires") < gate.index("/claim")


@pytest.mark.parametrize("window,bootstrap,allowed", [
    ("morning", False, True), ("evening", False, True), ("reconcile", True, True),
    ("morning", True, False), ("evening", True, False),
])
def test_rolling_window_preparation_arguments(window, bootstrap, allowed):
    block = COLLECT_WORKFLOW.read_text().split("- name: Prepare rolling proof from the active published checkpoint", 1)[1]
    shell = block.split("run: |", 1)[1].split("          if [[ -s rolling-prepared", 1)[0]
    result = subprocess.run(["bash", "-c", 'python() { echo "$@"; }\n' + textwrap.dedent(shell)],
        capture_output=True, text=True, timeout=5, env=dict(os.environ, INPUT_WINDOW_NAME=window, ROLLING_MODE="1",
        INPUT_ROLLING_BOOTSTRAP=str(bootstrap).lower(), ALLOW_COLD_START=str(window == "reconcile").lower()))
    assert (result.returncode == 0) == allowed
    assert ("scripts/prepare_rolling_etf_publication.py" in result.stdout) == allowed
    assert ("--bootstrap" in result.stdout) == (allowed and bootstrap)


@pytest.mark.parametrize("override,allowed", [
    ({}, True), ({"CLOCK": "1029"}, True), ({"CLOCK": "0944"}, False),
    ({"CLOCK": "1030"}, False), ({"TODAY": "2026-12-15"}, False),
    ({"GITHUB_SHA": "b"*40}, False), ({"GITHUB_RUN_ATTEMPT": "2"}, False),
    ({"INPUT_PIPELINE_ATTEMPT_COUNT": "2"}, False), ({"INPUT_WINDOW_NAME": "morning"}, False),
    ({"INPUT_RUN_KEY": "daily-market-data:2026-12-14:evening:v1"}, False),
    ({"PIPELINE_WINDOW_GATE_ENABLED": "false"}, False), ({"INPUT_DELEGATE_PUBLISH": "false"}, False),
    ({"GITHUB_REF": "refs/heads/topic"}, False), ({"ROLLING_MODE": "once:"}, False),
])
def test_rolling_scoped_admission(override, allowed):
    block = COLLECT_WORKFLOW.read_text().split("- name: Prepare rolling proof from the active published checkpoint", 1)[1]
    assert "startsWith(vars.FLOW_ROLLING_PERIODS_ENABLED, 'once:')" in block
    assert "ROLLING_MODE: ${{ vars.FLOW_ROLLING_PERIODS_ENABLED }}" in block
    shell = block.split("run: |", 1)[1].split("          if [[ -s rolling-prepared", 1)[0]
    key = "daily-market-data:2026-12-14:reconcile:v1"
    sha = "a"*40
    env = dict(os.environ, TODAY="2026-12-14", CLOCK="0945", GITHUB_SHA=sha,
        INPUT_RUN_KEY=key, INPUT_WINDOW_NAME="reconcile", INPUT_ROLLING_BOOTSTRAP="false",
        ALLOW_COLD_START="true", INPUT_DELEGATE_PUBLISH="true", PIPELINE_WINDOW_GATE_ENABLED="true",
        INPUT_PIPELINE_ATTEMPT_COUNT="1", GITHUB_REF="refs/heads/main", GITHUB_RUN_ATTEMPT="1",
        ROLLING_MODE=f"once:{sha}:{key}")
    result = subprocess.run(["bash", "-c", 'date() { echo "$TODAY $CLOCK"; }\npython() { echo "$@"; }\n'
        + textwrap.dedent(shell)], env={**env, **override}, capture_output=True, text=True, timeout=5, check=True)
    assert ("scripts/prepare_rolling_etf_publication.py" in result.stdout) == allowed
    assert ("--bootstrap" in result.stdout) == allowed


def test_date_major_recovery_chain_has_explicit_configured_timeouts() -> None:
    import re

    def job(path: Path, name: str) -> tuple[str, int | None]:
        match = re.search(rf"(?ms)^  {name}:\n(.*?)(?=^  [A-Za-z_][\w-]*:\n|\Z)", path.read_text())
        assert match, name
        body = match.group(1)
        timeout = re.search(r"(?m)^    timeout-minutes: ([0-9]+)$", body)
        return body, int(timeout.group(1)) if timeout else None

    gate_body, gate_timeout = job(COLLECT_WORKFLOW, "pipeline_window_gate")
    # Missing timeout would silently use the provider's 360-minute default.
    bounds = [
        job(WORKFLOWS / "register-recovery-plan.yml", "register")[1],
        gate_timeout,
        job(COLLECT_WORKFLOW, "recovery_execution_contract")[1],
        job(PUBLISH_WORKFLOW, "publish_window_gate")[1],
        job(PUBLISH_WORKFLOW, "publish")[1],
    ]
    assert all(type(value) is int and value > 0 for value in bounds)
    assert bounds == [5, 2, 25, 2, 20]
    assert sum(bounds) == 54  # Configured timeouts, not exact billed minutes or cleanup cost.
    assert "- uses:" not in gate_body
    assert "needs: pipeline_window_gate" in COLLECT_WORKFLOW.read_text()


def test_ordinary_collector_has_five_minute_headroom_for_measured_source_fetch() -> None:
    import re

    workflow = COLLECT_WORKFLOW.read_text()
    match = re.search(r"(?ms)^  collect:\n(.*?)(?=^  [A-Za-z_][\w-]*:\n|\Z)", workflow)
    assert match, "ordinary collect job must remain explicit"
    timeout = re.search(r"(?m)^    timeout-minutes: ([0-9]+)$", match.group(1))
    assert timeout, "ordinary collect job must not inherit the provider's default timeout"
    assert int(timeout.group(1)) == 25
    assert "--interval-seconds 300" in workflow
    assert 'source_pending="${{ steps.collection.outputs.pending }}"' in workflow
    assert 'echo "pending=true" >> "$GITHUB_OUTPUT"' in workflow


def test_source_checkpoints_precede_downstream_computation_and_finalize_after_qa():
    workflow = COLLECT_WORKFLOW.read_text()
    early = workflow.index("- name: Preserve collected source checkpoints before downstream computation")
    assert workflow.index("- name: Collect and validate official data") < early
    assert early < workflow.index("- name: Run opt-in PCF shadow parity")
    assert early < workflow.index("python -m trading_desk.etf_archive_adjacent")
    assert "--sources-only" in workflow[early:early + 900] and "--checkpoint-only" in workflow[early:early + 900]
    final = workflow.index("- name: Finalize previously archived official sources after computation")
    assert workflow.index("python scripts/build_history_bundle.py --snapshot dashboard-snapshot-base.json") < final
    assert final < workflow.index("- name: Materialize final dashboard after ETF state import")
    assert "--finalize-only" in workflow[final:final + 900]
    assert "--checkpoint-bundle source-checkpoint-bundle.json" in workflow[final:final + 900]


def test_market_data_split_has_watchdog_and_cloudflare_dispatch() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    watchdog = WATCHDOG_WORKFLOW.read_text(encoding="utf-8")
    legacy = LEGACY_WORKFLOW.read_text(encoding="utf-8")
    wrangler = (REPOSITORY_ROOT / "web/wrangler.jsonc").read_text(encoding="utf-8")
    worker = (REPOSITORY_ROOT / "web/worker/index.ts").read_text(encoding="utf-8")

    assert "schedule:" not in workflow
    assert "schedule:" in watchdog
    assert '- cron: "45 10 * * 1-5"' in watchdog
    assert '- cron: "30 1 * * 1-5"' in watchdog
    assert '- cron: "0 2 * * 1-5"' in watchdog
    assert "workflow_dispatch:" in workflow
    assert "workflow_dispatch:" in legacy
    assert "cancel-in-progress: false" in workflow
    assert "cancel-in-progress: false" in watchdog
    assert '"30 10 * * mon-fri"' in wrangler
    assert '"15 1 * * mon-fri"' in wrangler
    assert '"45 1 * * mon-fri"' in wrangler
    assert '"15 11 * * mon-fri"' in wrangler
    assert 'minute === "15"' in worker
    assert 'minute === "45"' in worker
    assert 'hour === "1"' in worker
    assert 'hour === "0"' not in worker
    assert "GITHUB_ACTIONS_TOKEN" in worker
    assert "market-data-collect.yml/dispatches" in worker
    assert "market-data-publish.yml/dispatches" in workflow
    assert "market-data-collect.yml/dispatches" in legacy
    assert 'ref: "main"' in worker
    assert 'collection_window: window' in worker
    assert 'run_key: runKey' in worker
    assert "response.status === 200 || response.status === 204" in worker
    assert 'console.error("Daily collection dispatch failed"' in worker
    assert "DISPATCH_RETRY_DELAYS_MS = [0, 1_000, 3_000]" in worker
    assert "LATE_SCHEDULE_THRESHOLD_MS = 5 * 60 * 1_000" in worker
    assert "isRetryableDispatchStatus" in worker
    assert "scheduleLagMs" in worker
    assert 'console.warn("GitHub workflow dispatch will be retried"' in worker


def test_pr2_moves_full_schedules_to_a_lightweight_watchdog() -> None:
    """The heavy workflow is dispatch-only; the watchdog owns failover schedules."""

    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    watchdog = WATCHDOG_WORKFLOW.read_text(encoding="utf-8")
    legacy = LEGACY_WORKFLOW.read_text(encoding="utf-8")
    wrangler = (REPOSITORY_ROOT / "web/wrangler.jsonc").read_text(encoding="utf-8")
    worker = (REPOSITORY_ROOT / "web/worker/index.ts").read_text(encoding="utf-8")

    github_schedules = [line for line in watchdog.splitlines() if "- cron:" in line]
    cloudflare_schedules = [
        line
        for line in wrangler.splitlines()
        if "mon-fri" in line or "sun-thu" in line
    ]
    assert len(github_schedules) == 3
    assert len(cloudflare_schedules) == 4
    assert "group: market-data-collect" in workflow
    assert "group: market-data-watchdog" in watchdog
    assert "cancel-in-progress: false" in workflow
    assert "schedule:" not in workflow
    assert "schedule:" not in legacy
    assert "concurrency" in workflow


def test_pr2_collect_hands_off_an_immutable_source_artifact() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")

    assert "delegate_publish:" in workflow
    assert "default: true" in workflow
    assert "Upload immutable collection source bundle" in workflow
    assert "market-data-collection-source-${{ github.run_id }}" in workflow
    assert "Dispatch resumable market-data publish workflow" in workflow
    assert "market-data-publish.yml/dispatches" in workflow
    assert "actions/upload-artifact@bbbca2ddaa5d8feaa63e36b76fdaad77386f024f" in workflow
    assert "needs.pipeline_window_gate.outputs.delegate_publish == 'true'" in workflow
    assert "needs.pipeline_window_gate.outputs.delegate_publish != 'true'" in workflow
    assert "Record collection resource budget" in workflow
    assert "report_stage_budget.py" in workflow
    assert "python -m pytest\n" not in workflow
    assert "python -m pytest -q" in workflow


def test_dispatchers_accept_github_200_and_204_and_fail_closed_on_incomplete_artifact() -> None:
    collect = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    watchdog = WATCHDOG_WORKFLOW.read_text(encoding="utf-8")
    legacy = LEGACY_WORKFLOW.read_text(encoding="utf-8")

    # The recovery publish dispatch adds a third GitHub 200/204 guard while
    # preserving the ordinary PCF and publish dispatch guards.
    assert collect.count('[[ "$STATUS_CODE" != "200" && "$STATUS_CODE" != "204" ]]') >= 3
    assert '[[ "$DISPATCH_CODE" != "200" && "$DISPATCH_CODE" != "204" ]]' in watchdog
    assert '[[ "$STATUS_CODE" != "200" && "$STATUS_CODE" != "204" ]]' in legacy
    assert collect.count("workflow_run_id") >= 2
    assert "workflow_run_id" in watchdog
    assert "workflow_run_id" in legacy
    assert "if: ${{ success() && steps.collection.outcome == 'success'" in collect


def test_stage_budget_cli_runs_from_repository_root(tmp_path: Path) -> None:
    output = tmp_path / "stage-budget.json"
    environment = os.environ.copy()
    environment.pop("PYTHONPATH", None)
    completed = subprocess.run(
        [
            sys.executable,
            "scripts/report_stage_budget.py",
            "--stage",
            "coreCollection",
            "--output",
            str(output),
        ],
        cwd=REPOSITORY_ROOT,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
    assert output.is_file()


def test_pr2_publish_is_dispatch_only_and_uses_targeted_smoke() -> None:
    workflow = PUBLISH_WORKFLOW.read_text(encoding="utf-8")

    assert "workflow_dispatch:" in workflow
    assert "schedule:" not in workflow
    assert "actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093" in workflow
    assert "run-id: ${{ inputs.source_run_id }}" in workflow
    assert "tests/unit/test_publish_read_models.py" in workflow
    assert "tests/unit/test_read_models.py" in workflow
    assert "python -m pytest -q" in workflow
    assert "Mark pipeline window terminal status" in workflow
    assert "report_stage_budget.py" in workflow
    assert "market-data-collect.yml/dispatches" not in workflow
    assert "leaseExpiresAt" in workflow
    assert "Publish lease has expired" in workflow


def test_pr2_watchdog_is_lightweight_and_dispatches_only_after_claim() -> None:
    workflow = WATCHDOG_WORKFLOW.read_text(encoding="utf-8")

    assert workflow.count("- cron:") == 3
    assert "pipeline-window-status.json" in workflow
    assert "pipeline-window-claim-request.json" in workflow
    assert "market-data-collect.yml/dispatches" in workflow
    assert "delegate_publish:\"true\"" in workflow
    assert "actions/checkout" not in workflow
    assert "setup-python" not in workflow
    assert "npm ci" not in workflow
    assert "pytest" not in workflow
    assert "timeout-minutes: 2" in workflow
    assert "fail closed" in workflow
    assert "actionsRunAttempt" in workflow
    assert "r2Bytes:0" in workflow


def test_pr2_pcf_workflow_is_independent_and_checkpoint_resumable() -> None:
    workflow = PCF_WORKFLOW.read_text(encoding="utf-8")

    assert "workflow_dispatch:" in workflow
    assert "schedule:" not in workflow
    assert "Build independent exact-date PCF v2 plan" in workflow
    assert "--official-live" in workflow
    assert "Capture exact PCF v2 items with D1 checkpoints" in workflow
    assert "capture_sse_pcf_v2" in workflow
    assert "--max-items \"$PCF_CAPTURE_MAX_ITEMS\"" in workflow
    assert "--max-seconds \"$PCF_CAPTURE_MAX_SECONDS\"" in workflow
    assert "PCF_CAPTURE_MAX_ITEMS: \"600\"" in workflow
    assert "PCF_CAPTURE_MAX_SECONDS: \"840\"" in workflow
    assert "timeout-minutes: 20" in workflow
    assert "Finalize independent PCF v2 canonical checkpoint" in workflow
    assert "finalize_sse_pcf_v2" in workflow
    assert "summarize_pcf_v2_history" in workflow
    assert "Fail PCF workflow on unresolved checkpoint state" in workflow
    assert "penetration capability remains unchanged" in workflow
    assert "/api/v1/admin/pcf-capture" not in workflow
    assert "market-data-collect.yml" not in workflow
    assert "market-data-publish.yml" not in workflow
    assert "report_stage_budget.py" in workflow


def test_pr2_ci_covers_python_and_web_without_schedules() -> None:
    workflow = CI_WORKFLOW.read_text(encoding="utf-8")

    assert "pull_request:" in workflow
    assert "push:" in workflow
    assert "web-ci:" in workflow
    assert "npm ci" in workflow
    assert "npm test" in workflow
    assert "npm run lint" in workflow
    assert "actions/setup-node@249970729cb0ef3589644e2896645e5dc5ba9c38" in workflow


def test_publish_checks_all_candidate_capabilities_before_activation() -> None:
    workflow = PUBLISH_WORKFLOW.read_text(encoding="utf-8")

    penetration_check = workflow.index("Check ETF penetration capability contract before activation")
    dashboard_stage = workflow.index("Stage dashboard candidate")
    dashboard_activate = workflow.index("Verify and activate dashboard candidate")
    penetration_stage = workflow.index("Check and stage ETF penetration candidate")

    assert penetration_check < dashboard_stage
    assert penetration_check < dashboard_activate
    assert workflow.count("--slot etf_penetration --output penetration-capabilities.json") == 1
    assert penetration_check < penetration_stage


def test_pr1_pipeline_window_gate_precedes_heavy_collection() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    watchdog = WATCHDOG_WORKFLOW.read_text(encoding="utf-8")
    wrangler = (REPOSITORY_ROOT / "web/wrangler.jsonc").read_text(encoding="utf-8")
    worker = (REPOSITORY_ROOT / "web/worker/index.ts").read_text(encoding="utf-8")
    claim_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/claim/route.ts").read_text(encoding="utf-8")
    status_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/status/route.ts").read_text(encoding="utf-8")
    recovery_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/recovery/route.ts").read_text(encoding="utf-8")
    recovery_claim_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/recovery/claim/route.ts").read_text(encoding="utf-8")
    recovery_status_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/recovery/status/route.ts").read_text(encoding="utf-8")
    migration = (REPOSITORY_ROOT / "web/drizzle/0010_fair_jasper_sitwell.sql").read_text(encoding="utf-8")
    recovery_migration = (REPOSITORY_ROOT / "web/drizzle/0011_futuristic_namora.sql").read_text(encoding="utf-8")
    recovery_index_migration = (REPOSITORY_ROOT / "web/drizzle/0012_boring_tyger_tiger.sql").read_text(encoding="utf-8")
    pipeline_window = (REPOSITORY_ROOT / "web/app/lib/pipeline-window.ts").read_text(encoding="utf-8")

    assert "pipeline_window_gate:" in workflow
    assert "needs: pipeline_window_gate" in workflow
    assert "if: ${{ needs.pipeline_window_gate.outputs.should_run == 'true' && needs.pipeline_window_gate.outputs.recovery_id == '' }}" in workflow
    assert "FLOW_PIPELINE_WINDOW_URL/status?runKey=" in workflow
    assert "FLOW_PIPELINE_WINDOW_URL/claim" in workflow
    assert "Mark pipeline window running" in workflow
    assert "Mark pipeline window terminal status" in workflow
    assert "setup-python" in workflow
    assert workflow.index("Claim or skip pipeline window") < workflow.index("setup-python")
    assert "run_key:" in workflow
    assert "window_name:" in workflow
    assert "target_date:" in workflow
    assert "lease_owner:" in workflow
    assert "Concurrency is not cross-scheduler deduplication." in workflow
    assert "pipeline_window is the idempotency boundary" in workflow

    # Production activation is a coordinated contract. A missing GitHub
    # variable defaults to the enabled gate, while an explicit 0 remains the
    # shared rollback switch for both GitHub entry points.
    assert '"PIPELINE_WINDOW_GATE_ENABLED": "1"' in wrangler
    assert "vars.PIPELINE_WINDOW_GATE_ENABLED || '1'" in workflow
    assert "vars.PIPELINE_WINDOW_GATE_ENABLED || '1'" in watchdog
    assert "watchdog will not claim or dispatch" in watchdog
    assert watchdog.index("PIPELINE_WINDOW_GATE_ENABLED") < watchdog.index("FLOW_PIPELINE_WINDOW_URL/status?runKey=")

    assert "PIPELINE_WINDOW_GATE_ENABLED" in worker
    assert "claimPipelineWindow" in worker
    assert "buildPipelineRunKey" in worker
    assert "decision !== \"acquired\" && claim.decision !== \"takeover\"" in worker
    assert 'run_key: runKey' in worker
    assert 'window_name: window' in worker
    assert 'targetDate: null' in worker
    assert 'target_date: ""' in worker
    assert 'lease_owner: leaseOwner' in worker
    assert "pipeline_window" in migration
    assert "CREATE INDEX `pipeline_window_status_lease_idx`" in migration
    assert "ALTER TABLE" not in migration
    assert "ON CONFLICT(run_key) DO UPDATE" in pipeline_window
    assert "WHERE pipeline_window.recovery_id IS NULL" in pipeline_window
    assert "pipeline_window.status NOT IN" in pipeline_window
    assert "SELECT-then-UPDATE" in pipeline_window
    assert "pipeline_window_not_found" in status_route
    assert "secureEqual" in claim_route

    # R1 recovery is opt-in and must gate before any heavyweight runner setup.
    assert "recovery_id:" in workflow
    assert "PIPELINE_RECOVERY_ENABLED: ${{ vars.PIPELINE_RECOVERY_ENABLED || '0' }}" in workflow
    assert "/recovery/claim" in workflow
    assert "/recovery/status" in workflow
    assert workflow.index("/recovery/claim") < workflow.index("setup-python")
    publish = PUBLISH_WORKFLOW.read_text(encoding="utf-8")
    assert "recovery_id:" in publish
    assert "PIPELINE_RECOVERY_ENABLED: ${{ vars.PIPELINE_RECOVERY_ENABLED || '0' }}" in publish
    assert "/recovery?recoveryId=" in publish
    assert publish.index("/recovery?recoveryId=") < publish.index("Checkout producer")
    assert "missing a valid attempt generation" in publish
    assert "Recovery claim response identity or attempt generation is invalid" in workflow
    assert "pipeline_window_recovery" in recovery_migration
    assert "ALTER TABLE `pipeline_window` ADD `recovery_id`" in recovery_migration
    assert "pipeline_window_recovery_active_run_uq" in recovery_index_migration
    assert "WHERE status IN ('ACTIVE', 'PAUSED')" in recovery_index_migration
    assert "DROP" not in recovery_migration.upper()
    assert "DELETE" not in recovery_migration.upper()
    assert "TRUNCATE" not in recovery_migration.upper()
    assert "DROP" not in recovery_index_migration.upper()
    assert "DELETE" not in recovery_index_migration.upper()
    assert "TRUNCATE" not in recovery_index_migration.upper()
    assert "secureEqual" in recovery_route
    assert "secureEqual" in recovery_claim_route
    assert "secureEqual" in recovery_status_route
    assert "PIPELINE_RECOVERY_ENABLED" not in wrangler


def test_pcf_capture_control_plane_is_additive_and_worker_upload_is_streaming() -> None:
    capture = (REPOSITORY_ROOT / "web/app/api/v1/admin/pcf-capture/route.ts").read_text(encoding="utf-8")
    upload = (REPOSITORY_ROOT / "web/app/api/v1/admin/pcf-capture/object/route.ts").read_text(encoding="utf-8")
    schema = (REPOSITORY_ROOT / "web/db/schema.ts").read_text(encoding="utf-8")

    assert "pcf_capture_job" in schema
    assert "pcf_capture_item" in schema
    assert "history_artifact_pointer" in schema
    assert "BLOCKED_UNIVERSE_ANOMALY" in capture
    assert "ITEM_BATCH_SIZE = 25" in capture
    assert "request.body" in upload
    assert "arrayBuffer()" not in upload
    assert "text()" not in upload
    assert "RAW_BUCKET.put(objectKey, request.body" in upload
    assert "sha256: objectSha256" in upload
    assert "!contentLengthHeader" in upload
    assert "items: items.results" in capture
    history = (REPOSITORY_ROOT / "web/app/api/v1/admin/history-artifact/route.ts").read_text(encoding="utf-8")
    assert "history_artifact_pointer" in history
    assert "pointerFor(runtime" in history
    assert "R2_BUCKET.list" not in history
    artifact = (REPOSITORY_ROOT / "web/app/api/v1/admin/pcf-capture/artifact/route.ts").read_text(encoding="utf-8")
    finalize = (REPOSITORY_ROOT / "web/app/api/v1/admin/pcf-capture/finalize/route.ts").read_text(encoding="utf-8")
    assert "request.body" in artifact
    assert "pcf_artifact_not_verified" in finalize
    assert "pcf_manifest_not_verified" in finalize
    assert "history_artifact_pointer" in finalize
    lease = (REPOSITORY_ROOT / "web/app/api/v1/admin/pcf-capture/lease/route.ts").read_text(encoding="utf-8")
    assert "lease_expires_at" in lease
    assert "pcf_capture_lease_unavailable" in lease


def test_github_actions_use_node24_compatible_pinned_revisions() -> None:
    workflow_text = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (REPOSITORY_ROOT / ".github/workflows").glob("*.yml")
    )
    assert "actions/checkout@v4" not in workflow_text
    assert "actions/setup-python@v5" not in workflow_text
    assert "actions/upload-artifact@v4" not in workflow_text
    assert "actions/setup-node@v4" not in workflow_text
    assert "actions/checkout@8e8c483db84b4bee98b60c0593521ed34d9990e8" in workflow_text
    assert "actions/setup-python@e797f83bcb11b83ae66e0230d6156d7c80228e7c" in workflow_text
    assert "actions/upload-artifact@bbbca2ddaa5d8feaa63e36b76fdaad77386f024f" in workflow_text
    assert "actions/setup-node@249970729cb0ef3589644e2896645e5dc5ba9c38" in workflow_text


def test_deploy_canary_waits_for_the_exact_worker_build_after_rollout() -> None:
    workflow = (REPOSITORY_ROOT / ".github/workflows/deploy-worker.yml").read_text(
        encoding="utf-8"
    )

    assert "pull_request:" in workflow
    assert "types: [closed]" in workflow
    assert '"web/**"' in workflow
    assert '"config/resource-budget.json"' in workflow
    assert "github.event.pull_request.merged == true" in workflow
    assert "FLOW_SOURCE_SHA: ${{ github.event.pull_request.merge_commit_sha || github.sha }}" in workflow
    assert "ref: ${{ github.event.pull_request.merge_commit_sha || github.sha }}" in workflow
    assert "push:" not in workflow

    assert "Set build metadata" in workflow
    assert "FLOW_BUILD_SHA=${FLOW_SOURCE_SHA}" in workflow
    assert workflow.index("Set build metadata") < workflow.index(
        "Run Web lint and production contract tests"
    )
    assert workflow.index("Set build metadata") < workflow.index(
        "Deploy Worker and static assets"
    )
    assert "for attempt in $(seq 1 20)" in workflow
    assert "build_check=$FLOW_SOURCE_SHA&attempt=$attempt" in workflow
    assert '"Cache-Control: no-cache"' in workflow
    assert "Verified deployed Worker build identity" in workflow
    assert "did not expose build SHA" in workflow
    assert "grep -FiE" not in workflow


def test_daily_collection_retries_network_failures_and_archives_pending_sources() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")

    assert "MAX_ATTEMPTS=3" in workflow
    assert "PCF_MAX_CODES=16" in workflow
    assert "--pcf-max-codes \"$PCF_MAX_CODES\"" in workflow
    assert "SOURCE_READINESS_ATTEMPTS=18" not in workflow
    assert "sleep 120" not in workflow
    assert "id: collection" in workflow
    assert 'echo "pending=false" >> "$GITHUB_OUTPUT"' in workflow
    assert 'echo "pending=true" >> "$GITHUB_OUTPUT"' in workflow
    assert 'source_pending="${{ steps.collection.outputs.pending }}"' in workflow
    assert "Official source date is not ready" in workflow
    assert "Collection window pending" in workflow
    assert 'timeliness.requested_date_coverage' in workflow
    assert "pending_domains" in workflow
    assert '.status == "archived_pending"' in workflow
    assert '.error_type == "ConnectionError"' in workflow
    assert '.error_type == "HTTPError"' in workflow
    assert workflow.index("Build dashboard snapshot") < workflow.index(
        "Build verified archive and publish bundle"
    )
    assert workflow.index("Archive raw evidence and publish normalized data") < workflow.index(
        "Verify deployed dashboard read-model capabilities"
    )
    assert workflow.index("Archive raw evidence and publish normalized data") < workflow.index(
        "Build ETF-to-stock daily partitions from archived R2 inputs"
    )
    assert workflow.index("Verify deployed dashboard read-model capabilities") < workflow.index(
        "Build immutable dashboard and penetration read models offline"
    )
    assert workflow.index("Stage immutable dashboard read-model candidate") < workflow.index(
        "Verify staged dashboard read-model candidate"
    )
    assert "build_stock_pressure_state.py" in workflow
    assert "--daily-partitions stock-flow-history.json" in workflow
    assert "Build ETF-to-stock daily partitions from archived R2 inputs" in workflow
    assert "fetch_stock_flow_history_inputs.py" in workflow
    assert "build_stock_flow_history.py" in workflow
    assert "publish_stock_flow_history.py" in workflow
    assert "--lineage-report stock-flow-fetch-report.json" in workflow
    assert "--inventory pcf-inventory.json" in workflow
    assert "Build immutable dashboard and penetration read models offline" in workflow
    assert "--require-materialized" in workflow
    assert "--read-model-dir read-models-full" in workflow
    assert "--slot dashboard" in workflow
    assert "--slot etf_penetration" in workflow
    assert "check_release_capabilities.py" in workflow
    assert "verify_published_release.py" in workflow
    assert "--repeat 100" not in workflow
    assert "--result-output dashboard-read-model-publish.json" in workflow
    assert "'.status == \"staged_candidate\"'" in workflow
    assert "Activate canary-verified dashboard candidate" in workflow
    assert '"Snapshot is pending source confirmation' in workflow
    assert "Fail loudly on unresolved source errors" in workflow
    assert "Collection archived partial evidence but still has unresolved source errors." in workflow


def test_daily_collection_gate_keeps_pending_and_blocked_out_of_publish_verification() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    collection_step = workflow.split(
        "      - name: Collect and validate official data\n", maxsplit=1
    )[1].split("      - name: Preserve collected source checkpoints", maxsplit=1)[0]

    filters = []
    cursor = 0
    marker = "if jq -e '"
    while len(filters) < 2:
        start = collection_step.index(marker, cursor) + len(marker)
        end = collection_step.index("'", start)
        filters.append(collection_step[start:end])
        cursor = end + 1
    ready_filter, pending_filter = filters

    def matches(filter_text: str, quality: dict[str, object]) -> bool:
        result = subprocess.run(
            ["jq", "-e", filter_text],
            input=json.dumps(quality),
            text=True,
            capture_output=True,
            check=False,
        )
        return result.returncode == 0

    for gate in ("pass", "conditional_pass"):
        quality = {"phase0_gate_status": gate, "errors": [], "findings": []}
        assert matches(ready_filter, quality)
        assert not matches(pending_filter, quality)

    pending = {
        "phase0_gate_status": "pending",
        "errors": [],
        "findings": [
            {
                "check_id": "timeliness.requested_date_coverage",
                "status": "warn",
                "dataset": "szse_etf",
            }
        ],
    }
    assert not matches(ready_filter, pending)
    assert matches(pending_filter, pending)

    blocked_coverage_failure = {
        "phase0_gate_status": "blocked",
        "errors": [],
        "findings": [
            {
                "check_id": "timeliness.requested_date_coverage",
                "status": "fail",
                "dataset": "szse_etf",
            }
        ],
    }
    assert not matches(ready_filter, blocked_coverage_failure)
    assert not matches(pending_filter, blocked_coverage_failure)
    assert not matches(
        pending_filter,
        {**pending, "errors": [{"error_type": "HTTPError"}]},
    )

    source_bundle_step = workflow.split(
        "      - name: Verify immutable collection source bundle\n", maxsplit=1
    )[1].split("      - name: Bind pipeline window to verified source date", maxsplit=1)[0]
    assert "steps.collection.outputs.phase0_gate == 'pass'" in source_bundle_step
    assert "steps.collection.outputs.phase0_gate == 'conditional_pass'" in source_bundle_step
    assert "steps.collection.outputs.phase0_gate != 'blocked'" not in source_bundle_step


def test_stock_flow_history_uses_etf_snapshot_dates_for_previous_share_anchor() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    history_step = workflow.split(
        "Build ETF-to-stock daily partitions from archived R2 inputs",
        maxsplit=1,
    )[1].split("Publish ETF-to-stock daily partitions", maxsplit=1)[0]

    assert "scripts/select_recent_trading_dates.py" in history_step
    assert '--end-date "$AS_OF" --count 22' in history_step
    assert "--stock-flow-calendar stock-flow-calendar.json" in history_step
    assert ".sourceSnapshots[]?.date" not in history_step
    assert "market-history.json > stock-flow-dates.txt" not in history_step


def test_pcf_shadow_parity_is_explicitly_opt_in_and_never_published() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    script = (REPOSITORY_ROOT / "scripts/run_pcf_shadow_parity.py").read_text(encoding="utf-8")
    summary = (REPOSITORY_ROOT / "scripts/summarize_pcf_shadow.py").read_text(encoding="utf-8")
    parity = (REPOSITORY_ROOT / "src/trading_desk/pcf_parity.py").read_text(encoding="utf-8")

    assert "run_pcf_shadow:" in workflow
    assert "default: false" in workflow
    assert "inputs.run_pcf_shadow == true" in workflow
    assert "Run opt-in PCF shadow parity (never published)" in workflow
    assert "reports/pcf-shadow/*.json" in workflow
    assert "--data-root \".shadow/pcf-v2/${DATES[2]}\"" in workflow
    assert "productionPublishCalls" in parity
    assert "/api/v1/admin/import" not in script
    assert "--required-days" in summary
    assert "default=5" in summary


def test_pcf_v2_exact_capture_is_owned_by_independent_workflow() -> None:
    collect_workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    pcf_workflow = PCF_WORKFLOW.read_text(encoding="utf-8")
    capture = (REPOSITORY_ROOT / "scripts/capture_sse_pcf_v2.py").read_text(encoding="utf-8")
    finalize = (REPOSITORY_ROOT / "scripts/finalize_sse_pcf_v2.py").read_text(encoding="utf-8")
    object_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pcf-capture/object/route.ts").read_text(encoding="utf-8")

    assert "Build automatic PCF v2 exact-date capture plan" not in collect_workflow
    assert "Capture resumable PCF v2 exact-date XML" not in collect_workflow
    assert "Finalize complete PCF v2 canonical shadow" not in collect_workflow
    assert "Summarize PCF v2 five-day shadow gate" not in collect_workflow
    assert "Dispatch independent PCF v2 checkpoint workflow" in collect_workflow
    assert "steps.dates.outputs.latest" in collect_workflow
    pcf_dispatch = collect_workflow[collect_workflow.index("Dispatch independent PCF v2 checkpoint workflow") :]
    assert "continue-on-error: true" in pcf_dispatch
    assert "pcf-dispatch-evidence.json" in collect_workflow
    assert "Build independent exact-date PCF v2 plan" in pcf_workflow
    assert "Capture exact PCF v2 items with D1 checkpoints" in pcf_workflow
    assert "Finalize independent PCF v2 canonical checkpoint" in pcf_workflow
    assert "--official-live" in pcf_workflow
    assert "python -m scripts.capture_sse_pcf_v2" in pcf_workflow
    assert "python -m scripts.finalize_sse_pcf_v2" in pcf_workflow
    assert "python -m scripts.summarize_pcf_v2_history" in pcf_workflow
    assert "reports/pcf-v2/checkpoint-summary.json" in pcf_workflow
    assert '--arg requiredDays "1"' in collect_workflow
    assert "DATE_MISMATCH" in capture
    assert "pendingCodes" in finalize
    assert "blockedCodes" in finalize
    assert "unknownCodes" in finalize
    assert "market-data/pcf-v2/degraded" not in finalize
    assert "productionPublishCalls" in finalize
    assert "export async function GET" in object_route
    assert "pcf_exact_object_lineage_mismatch" in object_route


def test_production_canary_isolated_from_daily_collection() -> None:
    workflow = (
        REPOSITORY_ROOT / ".github/workflows/production-canary.yml"
    ).read_text(encoding="utf-8")

    assert '- cron: "30 2 * * 1"' in workflow
    assert "workflow_dispatch:" in workflow
    assert "--repeat 100" in workflow
    assert "--slot dashboard" in workflow
    assert "Resolve active release" in workflow
    assert "buildSha" in workflow
    assert "cancel-in-progress: false" in workflow


def test_daily_collection_does_not_publish_empty_stock_flow_over_a_complete_index() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")

    assert "Check ETF stock-flow read-model readiness" in workflow
    assert "etfStockFlow.available == true" in workflow
    assert "((.etfStockFlow.coverage.stockCount // 0) > 0)" in workflow
    assert 'steps.stock_flow.outputs.ready' in workflow
    readiness_index = workflow.index("Check ETF stock-flow read-model readiness")
    build_index = workflow.index("Build immutable dashboard and penetration read models offline")
    stage_index = workflow.index("Stage immutable dashboard read-model candidate")
    assert readiness_index < build_index < stage_index


def test_stock_flow_history_is_bounded_and_current_partition_is_required() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")

    assert "--stock-flow-calendar stock-flow-calendar.json" in workflow
    assert "$previous[0].availableDates" not in workflow
    assert "stock-flow-dates.txt" in workflow
    assert '--end-date "$AS_OF" --count 22' in workflow
    assert "--require-current" in workflow
    assert "stock-flow-history.json" in workflow
    assert "availableDates | index($asOf) != null" in workflow


def test_incomplete_stock_flow_history_blocks_pipeline_completion_without_blocking_dashboard() -> None:
    collect = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    publish = PUBLISH_WORKFLOW.read_text(encoding="utf-8")
    live_runner = (REPOSITORY_ROOT / "scripts/run_live_recovery.py").read_text(encoding="utf-8")
    history_step = collect.split(
        "Build ETF-to-stock daily partitions from archived R2 inputs",
        maxsplit=1,
    )[1].split("Publish ETF-to-stock daily partitions", maxsplit=1)[0]
    collect_terminal = collect.split("Mark pipeline window terminal status", maxsplit=1)[1]
    publish_terminal = publish.split("Mark pipeline window terminal status", maxsplit=1)[1]

    # The collector may continue far enough to publish the independent
    # dashboard slot, but it must preserve a machine-readable failure state.
    assert "continue-on-error: true" in history_step
    assert 'write_history_status "FAILED_RETRYABLE" "stock_flow_history_input_fetch_failed"' in history_step
    assert 'write_history_status "BLOCKED_QUALITY" "stock_flow_history_lineage_mismatch"' in history_step
    assert 'write_history_status "BLOCKED_QUALITY" "stock_flow_history_lineage_invalid"' in history_step
    assert 'write_history_status "READY"' in history_step
    assert "stock-flow-history-status.json" in collect
    assert 'ETF-to-stock history did not complete: $history_status' in collect

    # Both the local rollback path and delegated publisher prefer the explicit
    # history state over the generic workflow result.
    assert collect_terminal.index('HISTORY_STATUS=') < collect_terminal.index('${{ job.status }}')
    assert 'ERROR_CODE="${HISTORY_ERROR_CODE:-stock_flow_history_incomplete}"' in collect_terminal
    assert 'ERROR_CODE="${HISTORY_ERROR_CODE:-stock_flow_history_fetch_failed}"' in collect_terminal
    assert "stock-flow-history-status.json" in publish
    assert 'echo "penetration_status=$HISTORY_STATUS"' in publish
    assert publish_terminal.index('PENETRATION_STATUS=') < publish_terminal.index('${{ job.status }}')
    assert 'ERROR_CODE="${HISTORY_ERROR_CODE:-stock_flow_history_incomplete}"' in publish_terminal
    assert 'ERROR_CODE="${HISTORY_ERROR_CODE:-stock_flow_history_fetch_failed}"' in publish_terminal
    assert 'if [[ "$STATUS" != "COMPLETED" ]]' in publish_terminal
    assert 'exit 1' in publish_terminal
    assert 'publication_as_of_mismatch' in collect_terminal
    assert 'publication_as_of_mismatch' in publish_terminal
    assert 'completionAsOf' in collect_terminal
    assert 'completionAsOf' in publish_terminal
    assert 'publicationStatus' in collect_terminal
    assert 'publicationStatus' in publish_terminal
    assert 'if [[ "$HISTORY_STATUS" == "READY" && -s stock-flow-catalog.json && -s stock-flow-history.json ]]' in publish
    assert 'HISTORY_STATUS="BLOCKED_QUALITY"' in publish

    # Core dashboard publication remains available while penetration is
    # blocked, preserving the intentional slot separation.
    assert "--slot dashboard" in publish
    assert "--output-dir read-models-dashboard" in publish


def test_ordinary_pipeline_completion_requires_exact_confirmed_target_date() -> None:
    pipeline_window = (REPOSITORY_ROOT / "web/app/lib/pipeline-window.ts").read_text(encoding="utf-8")
    status_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/status/route.ts").read_text(encoding="utf-8")
    publish = PUBLISH_WORKFLOW.read_text(encoding="utf-8")

    assert "pipeline_window_completion_proof_required" in pipeline_window
    assert "pipeline_window_completion_not_confirmed" in pipeline_window
    assert "pipeline_window_completion_date_mismatch" in pipeline_window
    assert "target_date IS NOT NULL AND target_date = ?" in pipeline_window
    assert "completionAsOf" in status_route
    assert "publicationStatus" in status_route
    # The delegated publisher must reject an older confirmed fallback before
    # it can close the business window.
    assert '.publication.status == "confirmed" and $targetDate != "" and .asOf == $targetDate' in publish


def test_ordinary_collection_binds_verified_snapshot_date_before_publish() -> None:
    collect = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    watchdog = WATCHDOG_WORKFLOW.read_text(encoding="utf-8")
    worker = (REPOSITORY_ROOT / "web/worker/index.ts").read_text(encoding="utf-8")
    publish = PUBLISH_WORKFLOW.read_text(encoding="utf-8")

    # Every scheduler carries only the window date. The source date is bound
    # after the collector verifies the immutable confirmed snapshot.
    assert "targetDate: null" in worker
    assert "target_date: \"\"" in worker
    assert "targetDate:null" in watchdog
    assert "target_date:\"\"" in watchdog
    assert "--argjson targetDate null" in collect
    assert 'echo "target_date="' in collect
    assert "resolved_target_date" in collect
    assert "/target" in collect
    assert 'steps.target_binding.outcome == \'success\'' in collect
    assert '--arg targetDate "$RESOLVED_TARGET_DATE"' in collect
    assert '"$COMPLETION_AS_OF" != "$RESOLVED_TARGET_DATE"' in collect
    assert "Refuse publication when pipeline window gate is disabled" in collect
    assert "refusing publication without an atomic target-date binding" in collect
    source_step = collect.split("- name: Verify immutable collection source bundle", maxsplit=1)[1].split(
        "- name: Upload immutable collection source bundle", maxsplit=1
    )[0]
    assert "delegate_publish" not in source_step
    assert collect.index("Verify immutable collection source bundle") < collect.index(
        "Bind pipeline window to verified source date"
    ) < collect.index("Upload immutable collection source bundle") < collect.index(
        "Dispatch resumable market-data publish workflow"
    )

    # The publisher consumes the resolved date and keeps the exact confirmed
    # equality proof; pending/older fallback snapshots cannot be published.
    assert "Resolved source snapshot date (must equal snapshot.asOf)" in publish
    assert ".publication.status == \"confirmed\" and $targetDate != \"\" and .asOf == $targetDate" in publish
    assert "publication_as_of_mismatch windowDate=" in publish
    assert 'SNAPSHOT_PATH=".collection-source/dashboard-snapshot.json"' in publish
    assert ".publication.status == \"pending\"" not in publish.split(
        "- name: Verify source artifact identity", maxsplit=1
    )[1].split("- uses: actions/setup-python", maxsplit=1)[0]


def test_empty_unavailable_stock_flow_catalog_does_not_block_dashboard_bundle() -> None:
    collect = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    publish = PUBLISH_WORKFLOW.read_text(encoding="utf-8")

    # The dashboard builder emits an empty catalog sidecar when PCF is not
    # ready. Both workflows must use the shared contract instead of treating
    # file existence as proof that penetration history has started.
    assert "scripts/verify_stock_flow_bundle.py" in collect
    assert "scripts/verify_stock_flow_bundle.py" in publish
    assert "STOCK_FLOW_DECISION" in publish
    assert "stock-flow-gate.json" in collect
    assert "stock-flow-gate.json" in publish
    assert 'STOCK_FLOW_GATE_VALID="$(jq -r' in collect
    assert 'STOCK_FLOW_GATE_VALID="$(jq -r' in publish


def test_sse_relay_has_an_independent_scheduled_smoke_check() -> None:
    workflow = (
        REPOSITORY_ROOT / ".github/workflows/access-smoke.yml"
    ).read_text(encoding="utf-8")

    assert '- cron: "30 0 * * 1"' in workflow
    assert "SOURCE_PROXY_URL: https://flow.xiaoker.com/api/v1/admin/source-proxy" in workflow
    assert "Authorization: Bearer $INGEST_API_KEY" in workflow
    assert "sqlId=COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L" in workflow
    assert "Authenticated, allowlisted SSE fallback transport is healthy." in workflow


def test_r2_recovery_drill_is_read_only_and_preserves_evidence() -> None:
    workflow = (
        REPOSITORY_ROOT / ".github/workflows/r2-recovery-drill.yml"
    ).read_text(encoding="utf-8")

    assert "workflow_dispatch:" in workflow
    assert "historical_snapshot" in workflow
    assert "history-snapshot" in workflow
    assert "X-Flow-History-Snapshot-Sha256" in workflow
    assert "fetch_stock_flow_history_inputs.py" in workflow
    assert "r2_recovery_drill.py" in workflow
    assert "actions/upload-artifact@bbbca2ddaa5d8feaa63e36b76fdaad77386f024f" in workflow
    assert "r2 object put" not in workflow
    assert "d1 execute flow --remote --json" in workflow
    assert "--apply" not in workflow


def test_stock_flow_inventory_is_bounded_metadata_only_and_does_not_publish() -> None:
    workflow = (REPOSITORY_ROOT / ".github/workflows/stock-flow-inventory.yml").read_text(encoding="utf-8")
    script = (REPOSITORY_ROOT / "scripts/inventory_stock_flow_inputs.py").read_text(encoding="utf-8")

    assert "workflow_dispatch:" in workflow
    assert "market_history_daily" in workflow
    assert "inventory_stock_flow_inputs.py" in workflow
    assert "publish_stock_flow_history.py" not in workflow
    assert "history-import" not in workflow
    assert "metadata_only" in script
    assert "MAX_INVENTORY_DATES = 5" in script
    assert "MAX_ATTEMPTS = 2" in script
    assert "session.head(" in script
    assert "session.get(" not in script
    assert "response.close()" in script
    assert "probe_dates" in workflow
    assert "LIMIT 6" in workflow
    assert "--validate-range" in workflow
    assert "--explicit-dates" in workflow
    assert "WHERE trade_date >= '$START_DATE' AND trade_date <= '$END_DATE'" in workflow
    assert workflow.index("--validate-range") < workflow.index("npx wrangler d1 execute")
    assert "WHERE trade_date >= ?" not in workflow  # the validated CLI values are calendar-only


def test_r2_recovery_is_date_major_receipt_backed_and_never_falls_into_legacy_collector() -> None:
    collect = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    publish = PUBLISH_WORKFLOW.read_text(encoding="utf-8")
    live_runner = (REPOSITORY_ROOT / "scripts/run_live_recovery.py").read_text(encoding="utf-8")
    receipt_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/recovery/receipt/route.ts").read_text(encoding="utf-8")
    plan_route = (REPOSITORY_ROOT / "web/app/api/v1/admin/pipeline-window/recovery/plan/route.ts").read_text(encoding="utf-8")
    plan_helper = (REPOSITORY_ROOT / "web/app/lib/pipeline-recovery-plan.ts").read_text(encoding="utf-8")
    receipt_helper = (REPOSITORY_ROOT / "web/app/lib/recovery-receipt.ts").read_text(encoding="utf-8")

    assert "recovery_plan_sha256" in collect
    assert "recovery_data_date" in publish
    assert "recovery_stage" in publish
    assert "recovery_execution_contract:" in collect
    assert "scripts/run_live_recovery.py" in collect
    assert "scripts/recovery_lease_renew.py" in collect
    assert "--expected-plan-hash" in collect
    assert "live_recovery_multi_date_requires_date_major_dispatch" in live_runner
    assert "live_recovery_request_budget_exceeded" in live_runner
    assert "post_child_request_reserve" in live_runner
    assert "--inventory" in live_runner
    assert "needs.pipeline_window_gate.outputs.recovery_id == ''" in collect
    assert "needs.pipeline_window_gate.outputs.recovery_id != ''" in collect
    assert "dataDates | type == \"array\" and length >= 1 and length <= 3" in collect
    assert "recovery_plan_sha256 must be a lowercase SHA-256 digest." in collect
    assert collect.index("Approved recovery plan could not be verified before claim") < collect.index("pipeline-window-claim-request.json")
    assert "recovery_plan_sha256" in publish
    assert "recovery_data_date" in publish
    assert "recovery_stage" in publish
    assert "receipt" in receipt_route
    assert "MAX_RECEIPT_BYTES" in receipt_route
    assert "immutable_receipt_conflict" in receipt_route
    assert "readRecoveryPlanObject" in plan_route
    assert "plan_object_not_verified" in plan_helper
    assert "plan_semantic_sha256_mismatch" in plan_helper
    assert "scope_sha256" in plan_route
    assert "MAX_RECOVERY_PLAN_BYTES" in plan_helper
    assert "verifyRecoveryReceipt" in receipt_helper
    assert "receipt_output_date_mismatch" in receipt_helper
    assert "receipt_scope_binding_mismatch" in receipt_helper
    assert "parsePipelineRunKey" in receipt_helper
    assert "recovery-resource-metrics.json" in publish
    assert "recovery_completion_receipt_missing" in publish
    assert "Upload immutable recovery receipts" in publish
    assert "X-Flow-Recovery-Receipt-Key" in publish
    assert "X-Flow-Recovery-Receipt-Sha256" in publish
    assert "sha256sum" in publish
    assert publish.index("Create canonical recovery receipts") < publish.index("Upload immutable recovery receipts") < publish.index("Mark pipeline window terminal status")
    # A recovery plan can only write under its dedicated root; these paths are
    # explicitly rejected by the Python contract and by the workflow guard.
    assert "reports/phase0" in collect
    assert "Protected recovery path" in collect


def test_recovery_failure_evidence_is_bounded_and_visible_without_hidden_uploads() -> None:
    collect = COLLECT_WORKFLOW.read_text(encoding="utf-8")

    assert "recovery-live-failure.json" in collect
    assert "detail: ((.detail // \"\") | tostring | .[0:240])" in collect
    assert "runner did not produce a failure evidence file" in collect
    assert "include-hidden-files: true" not in collect


def test_r2_recovery_contract_commands_are_offline_and_bounded() -> None:
    executor = (REPOSITORY_ROOT / "scripts/execute_recovery_plan.py").read_text(encoding="utf-8")
    module = (REPOSITORY_ROOT / "src/trading_desk/recovery_execution.py").read_text(encoding="utf-8")
    assert "never calls D1/R2/GitHub" in executor
    assert "execute_recovery_plan" in executor
    assert "--max-requests" in executor
    assert "recovery_stage_runner_not_configured" in module
    assert "recovery_request_budget_exceeded" in module
    assert "SOURCE_UNAVAILABLE" in module
    assert "recovery_deadline_expired" in module
    assert "retry_attempts < 1 or retry_attempts > 3" in module


def test_source_readiness_ledger_only_runs_after_collection_attempt() -> None:
    workflow = COLLECT_WORKFLOW.read_text(encoding="utf-8")
    install_index = workflow.index("- name: Install collector")
    collection_index = workflow.index("- name: Collect and validate official data")
    readiness_start = workflow.index("      - name: Record source readiness ledger\n")
    readiness_end = workflow.find("\n      - name:", readiness_start + 1)
    readiness = workflow[readiness_start:readiness_end]

    assert "if: ${{ always() && (steps.collection.outcome == 'success' || steps.collection.outcome == 'failure') }}" in readiness
    assert install_index < collection_index < readiness_start
    assert "python scripts/build_source_readiness.py" in readiness
    assert "steps.collection.outcome != 'cancelled'" not in readiness
