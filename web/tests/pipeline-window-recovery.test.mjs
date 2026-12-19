import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { readFile } from "node:fs/promises";
import test from "node:test";
import {
  buildPipelineRunKey,
  claimPipelineWindow,
  getPipelineWindow,
  markPipelineWindow,
} from "../app/lib/pipeline-window.ts";
import {
  claimPipelineWindowRecovery,
  getPipelineWindowRecovery,
  markPipelineWindowRecovery,
  registerPipelineWindowRecovery,
} from "../app/lib/pipeline-window-recovery.ts";
import {
  canonicalJson,
  recoveryPlanObjectKey,
  sha256Hex,
  verifyArchiveProjectionRebind,
} from "../app/lib/pipeline-recovery-plan.ts";

test("archive rebind accepts NAV and market-margin range projections without admitting other identities", async () => {
  const hash = "a".repeat(64);
  const make = key => ({ runKey: "daily-market-data:2026-10-29:evening:v1", dataDates: ["2026-10-29"], maxDates: 1, maxRequests: 203, requiredStages: ["dashboard", "publish"], budgetManifest: { archivePhase0Source: { contract: "flow-phase0-archive-source-v1", calendar: { dates: ["2026-10-29"] }, files: [{ path: "data.csv", objectKey: key, sha256: "b".repeat(64), bytes: 100 }] } } });
  for (const [source, dataset, partition] of [
    ["sse", "etf_nav", "2026-10-29"],
    ["szse", "etf_nav", "2026-10-29"],
    ["sse", "margin_market_daily", "2026-10-27_2026-10-29"],
  ]) {
    const previous = make(`market-data/normalized/${source}/${dataset}/${partition}/${hash}/data.csv`);
    const next = structuredClone(previous);
    next.budgetManifest.archivePhase0Source.files[0].sha256 = "c".repeat(64);
    assert.notEqual((await verifyArchiveProjectionRebind(previous, next)).previousSourceFingerprint,
      (await verifyArchiveProjectionRebind(previous, next)).nextSourceFingerprint);
  }
  for (const [source, dataset, partition] of [
    ["sse", "etf_scale", "2026-10-29"],
    ["sse", "pcf", "2026-10-29"],
    ["sse", "etf_nav", "2026-10-27_2026-10-29"],
    ["sse", "margin_security_daily", "2026-10-27_2026-10-29"],
  ]) {
    const previous = make(`market-data/normalized/${source}/${dataset}/${partition}/${hash}/data.csv`);
    const next = structuredClone(previous);
    next.budgetManifest.archivePhase0Source.files[0].sha256 = "c".repeat(64);
    await assert.rejects(verifyArchiveProjectionRebind(previous, next), /archive_rebind_immutable_fact_changed/);
  }
});

test("archive rebind preserves facts, calendar and scope, changing only a legacy projection", async () => {
  const raw = { path: "raw.csv", objectKey: "market-data/raw/sse/margin_security_daily/2026-09-03/" + "a".repeat(64) + ".csv", sha256: "a".repeat(64), bytes: 10 };
  const projection = { path: "normalized.csv", objectKey: "market-data/normalized/sse/margin_security_daily/2026-09-03/" + "a".repeat(64) + "/data.csv", sha256: "b".repeat(64), bytes: 20 };
  const old = { runKey: "daily-market-data:2026-09-03:evening:v1", dataDates: ["2026-09-03"], maxDates: 1, maxRequests: 50, requiredStages: ["dashboard", "publish"], budgetManifest: { archivePhase0Source: { contract: "flow-phase0-archive-source-v1", calendar: { dates: ["2026-09-03"] }, files: [raw, projection] } } };
  const next = structuredClone(old);
  next.budgetManifest.archivePhase0Source.files[1].sha256 = "c".repeat(64);
  const proof = await verifyArchiveProjectionRebind(old, next);
  assert.notEqual(proof.previousSourceFingerprint, proof.nextSourceFingerprint);
  await assert.rejects(verifyArchiveProjectionRebind(old, old), /archive_rebind_no_projection_change/);
  for (const mutate of [
    p => { p.dataDates = ["2026-09-04"]; },
    p => { p.requiredStages.push("core_collection"); },
    p => { p.maxRequests++; },
    p => { p.budgetManifest.archivePhase0Source.calendar.dates.push("2026-09-04"); },
    p => { p.budgetManifest.archivePhase0Source.files[0].sha256 = "d".repeat(64); },
    p => { p.budgetManifest.archivePhase0Source.files.push(projection); },
    p => { p.budgetManifest.archivePhase0Source.files[1].objectKey = projection.objectKey.replace("margin_security_daily", "etf_daily"); },
  ]) {
    const invalid = structuredClone(next);
    mutate(invalid);
    await assert.rejects(verifyArchiveProjectionRebind(old, invalid), /archive_rebind_/);
  }
});

class D1Statement {
  constructor(database, sql, rowsWritten = 0) {
    this.database = database;
    this.sql = sql;
    this.values = [];
    this.rowsWritten = rowsWritten;
  }

  bind(...values) {
    this.values = values;
    return this;
  }

  run() {
    const result = this.database.prepare(this.sql).run(...this.values);
    const changes = Number(result.changes ?? 0);
    return {
      meta: {
        changes,
        rows_written: changes === 0 ? 0 : Math.max(changes, this.rowsWritten || changes),
      },
    };
  }

  first() {
    return this.database.prepare(this.sql).get(...this.values) ?? null;
  }
}

class LocalD1 {
  constructor({ failAtBatchIndex = null } = {}) {
    this.database = new DatabaseSync(":memory:");
    this.failAtBatchIndex = failAtBatchIndex;
  }

  prepare(sql) {
    return new D1Statement(this.database, sql);
  }

  batch(statements) {
    if (this.beforeBatch) {
      const hook = this.beforeBatch; this.beforeBatch = null; hook();
    }
    this.database.exec("BEGIN");
    const results = [];
    try {
      for (let index = 0; index < statements.length; index += 1) {
        if (this.failAtBatchIndex === index) {
          throw new Error("injected_mid_transaction_failure");
        }
        results.push(statements[index].run());
      }
      this.database.exec("COMMIT");
      return results;
    } catch (error) {
      this.database.exec("ROLLBACK");
      throw error;
    }
  }

  close() {
    this.database.close();
  }
}

class MemoryR2 {
  constructor() {
    this.objects = new Map();
    this.putCount = 0;
  }

  async head(key) {
    const item = this.objects.get(key);
    if (!item) return null;
    return {
      key,
      size: item.bytes.byteLength,
      customMetadata: { ...item.customMetadata },
      httpMetadata: { ...item.httpMetadata },
    };
  }

  async get(key) {
    const item = this.objects.get(key);
    if (!item) return null;
    const bytes = new Uint8Array(item.bytes);
    return {
      key,
      size: bytes.byteLength,
      customMetadata: { ...item.customMetadata },
      async arrayBuffer() {
        return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
      },
    };
  }

  async put(key, value, options = {}) {
    let bytes;
    if (typeof value === "string") {
      bytes = new TextEncoder().encode(value);
    } else if (value instanceof Uint8Array) {
      bytes = new Uint8Array(value);
    } else if (value instanceof ArrayBuffer) {
      bytes = new Uint8Array(value.slice(0));
    } else if (value && typeof value.arrayBuffer === "function") {
      bytes = new Uint8Array(await value.arrayBuffer());
    } else {
      throw new Error("unsupported_r2_value");
    }
    this.putCount += 1;
    this.objects.set(key, {
      bytes,
      customMetadata: { ...(options.customMetadata ?? {}) },
      httpMetadata: { ...(options.httpMetadata ?? {}) },
    });
    return this.head(key);
  }

  seed(key, bytes, customMetadata) {
    this.objects.set(key, {
      bytes: new Uint8Array(bytes),
      customMetadata: { ...customMetadata },
      httpMetadata: { contentType: "application/json" },
    });
  }
}

async function applyMigration(db, name) {
  const text = await readFile(new URL("../drizzle/" + name, import.meta.url), "utf8");
  for (const statement of text.split("--> statement-breakpoint")) {
    const sql = statement.trim();
    if (sql) db.database.exec(sql);
  }
}

async function createDatabase(options = {}) {
  const db = new LocalD1(options);
  await applyMigration(db, "0010_fair_jasper_sitwell.sql");
  await applyMigration(db, "0011_futuristic_namora.sql");
  await applyMigration(db, "0012_boring_tyger_tiger.sql");
  return db;
}

function input(runKey, owner = "recovery:owner01", extras = {}) {
  return {
    recoveryId: extras.recoveryId ?? "recovery-20260903-01",
    runKey,
    leaseOwner: owner,
    ...extras,
  };
}

function registrationInput(runKey, row, recoveryId = "recovery-20260903-01", extras = {}) {
  return {
    recoveryId,
    runKey,
    planKey: "repair-plan-20260903",
    planSha256: "a".repeat(64),
    scopeSha256: "b".repeat(64),
    expectedAttemptCount: Number(row.attempt_count),
    expectedUpdatedAt: row.updated_at,
    previousStateJson: JSON.stringify({
      status: row.status,
      attemptCount: row.attempt_count,
      updatedAt: row.updated_at,
      recoveryId: row.recovery_id ?? null,
    }),
    reasonCode: "controlled_recovery",
    approvalReference: "approval-20260903",
    authorizedAt: "2026-09-03T00:00:00.000Z",
    expiresAt: "2026-09-04T23:59:59.000Z",
    ...extras,
  };
}

async function recoveryPlanFixture(runKey, recoveryId = "recovery-20260903-01") {
  const base = {
    artifactRoot: `.recovery/${recoveryId}`,
    budgetManifest: { schemaVersion: 1, source: "test-fixture" },
    campaignId: "flow-recovery-test",
    contractVersion: "recovery-execution-v1",
    dataDates: ["2026-09-03"],
    deadline: "2026-09-30T00:00:00Z",
    maxDates: 1,
    maxRequests: 50,
    recoveryId,
    requiredStages: ["core_collection", "dashboard", "publish"],
    runKey,
    schemaVersion: 1,
    stateDir: `.recovery/${recoveryId}/state`,
  };
  const planSha256 = await sha256Hex(new TextEncoder().encode(canonicalJson(base)));
  const plan = { ...base, planHash: planSha256 };
  const planJson = JSON.stringify(plan);
  const scopeSha256 = await sha256Hex(new TextEncoder().encode(planJson));
  return {
    plan,
    planJson,
    planSha256,
    scopeSha256,
    planKey: recoveryPlanObjectKey(recoveryId, scopeSha256),
  };
}

async function completedWindow(db, windowName = "evening") {
  const now = new Date("2026-09-03T01:00:00.000Z");
  const runKey = buildPipelineRunKey("2026-09-03", windowName);
  await claimPipelineWindow(db, {
    runKey,
    windowDate: "2026-09-03",
    windowName,
    contractVersion: "v1",
    targetDate: "2026-09-03",
    leaseOwner: "normal:owner01",
  }, now);
  await markPipelineWindow(db, {
    runKey,
    leaseOwner: "normal:owner01",
    status: "COMPLETED",
    completionAsOf: "2026-09-03",
    publicationStatus: "confirmed",
  }, new Date("2026-09-03T01:00:01.000Z"));
  const row = await getPipelineWindow(db, runKey);
  assert.ok(row);
  assert.equal(row.status, "COMPLETED");
  assert.equal(row.recovery_id, null);
  return { now, runKey, row };
}

async function registerCompleted(db, windowName = "evening", recoveryId = "recovery-20260903-01", extras = {}) {
  const setup = await completedWindow(db, windowName);
  const registration = await registerPipelineWindowRecovery(
    db,
    registrationInput(setup.runKey, setup.row, recoveryId, extras),
    new Date("2026-09-03T02:00:00.000Z"),
  );
  return { ...setup, registration };
}

test("registration is immutable, idempotent and does not bind the pipeline row", async () => {
  const db = await createDatabase();
  try {
    const first = await registerCompleted(db);
    assert.equal(first.registration.decision, "registered");
    assert.equal(first.registration.recovery.status, "AUTHORIZED");
    const unbound = await getPipelineWindow(db, first.runKey);
    assert.equal(unbound.recovery_id, null);
    assert.equal(unbound.status, first.row.status);
    assert.equal(unbound.attempt_count, first.row.attempt_count);
    assert.equal(unbound.updated_at, first.row.updated_at);

    const second = await registerPipelineWindowRecovery(
      db,
      registrationInput(first.runKey, first.row),
      new Date("2026-09-03T02:01:00.000Z"),
    );
    assert.equal(second.decision, "already_registered");
    assert.equal(second.recovery.recovery_id, first.registration.recovery.recovery_id);

    await assert.rejects(
      registerPipelineWindowRecovery(
        db,
        registrationInput(first.runKey, first.row, first.registration.recovery.recovery_id, {
          scopeSha256: "c".repeat(64),
        }),
        new Date("2026-09-03T02:01:00.000Z"),
      ),
      /recovery_registration_conflict/,
    );
    await assert.rejects(
      registerPipelineWindowRecovery(
        db,
        registrationInput(first.runKey, first.row, first.registration.recovery.recovery_id, {
          previousStateJson: JSON.stringify({ status: "RUNNING" }),
        }),
        new Date("2026-09-03T02:01:00.000Z"),
      ),
      /recovery_registration_conflict/,
    );

    await assert.rejects(
      registerPipelineWindowRecovery(
        db,
        registrationInput(first.runKey, first.row, "recovery-20260903-02"),
        new Date("2026-09-03T02:01:00.000Z"),
      ),
      /recovery_scope_conflict/,
    );
    const recovery = await getPipelineWindowRecovery(db, first.registration.recovery.recovery_id);
    assert.equal(recovery.status, "AUTHORIZED");
  } finally {
    db.close();
  }
});

test("twenty concurrent recovery claims produce exactly one acquired result", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    const claimNow = new Date("2026-09-03T03:00:00.000Z");
    const results = await Promise.all(
      Array.from({ length: 20 }, (_, index) => claimPipelineWindowRecovery(
        db,
        input(setup.runKey, "recovery:owner" + String(index + 1).padStart(2, "0")),
        claimNow,
      )),
    );
    assert.equal(results.filter((result) => result.decision === "acquired").length, 1);
    assert.equal(results.filter((result) => result.decision === "skip_leased").length, 19);
    assert.equal(results.filter((result) => result.decision === "takeover").length, 0);
    assert.equal(results.find((result) => result.decision === "acquired").rowsWritten, 2);
    const row = await getPipelineWindow(db, setup.runKey);
    const recovery = await getPipelineWindowRecovery(db, setup.registration.recovery.recovery_id);
    assert.equal(row.recovery_id, setup.registration.recovery.recovery_id);
    assert.equal(row.attempt_count, 2);
    assert.equal(recovery.status, "ACTIVE");
  } finally {
    db.close();
  }
});

test("completed recovery claims are idempotent and a valid lease cannot be stolen", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    const first = await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner01"), new Date("2026-09-03T03:00:00.000Z"));
    const leased = await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner02"), new Date("2026-09-03T03:01:00.000Z"));
    assert.equal(first.decision, "acquired");
    assert.equal(leased.decision, "skip_leased");

    const completed = await markPipelineWindowRecovery(db, {
      recoveryId: setup.registration.recovery.recovery_id,
      runKey: setup.runKey,
      leaseOwner: "recovery:owner01",
      expectedAttemptCount: 2,
      status: "COMPLETED",
      latestReceiptKey: "receipts/2026-09-03.json",
    }, new Date("2026-09-03T03:05:00.000Z"));
    assert.equal(completed.recovery.status, "COMPLETED");
    const repeat = await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner03"), new Date("2026-09-03T03:06:00.000Z"));
    assert.equal(repeat.decision, "already_satisfied");
    assert.equal(repeat.rowsWritten, 0);
  } finally {
    db.close();
  }
});

test("running recovery can renew its lease without changing the attempt", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner01"),
      new Date("2026-09-03T03:00:00.000Z"),
    );
    const renewed = await markPipelineWindowRecovery(
      db,
      {
        recoveryId: setup.registration.recovery.recovery_id,
        runKey: setup.runKey,
        leaseOwner: "recovery:owner01",
        expectedAttemptCount: 2,
        status: "RUNNING",
        renewLease: true,
      },
      new Date("2026-09-03T03:05:00.000Z"),
    );
    assert.equal(renewed.row.status, "RUNNING");
    assert.equal(renewed.row.attempt_count, 2);
    assert.equal(renewed.row.lease_expires_at, "2026-09-03T03:20:00.000Z");
    const lateOwner = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner02"),
      new Date("2026-09-03T03:16:00.000Z"),
    );
    assert.equal(lateOwner.decision, "skip_leased");
  } finally {
    db.close();
  }
});

test("renewLease is rejected for terminal recovery status", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner01"),
      new Date("2026-09-03T03:00:00.000Z"),
    );
    await assert.rejects(
      markPipelineWindowRecovery(
        db,
        {
          recoveryId: setup.registration.recovery.recovery_id,
          runKey: setup.runKey,
          leaseOwner: "recovery:owner01",
          expectedAttemptCount: 2,
          status: "FAILED_RETRYABLE",
          renewLease: true,
        },
        new Date("2026-09-03T03:05:00.000Z"),
      ),
      /invalid_renew_lease/,
    );
  } finally {
    db.close();
  }
});

test("expired recovery lease can be taken over and late callbacks are rejected", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner01"), new Date("2026-09-03T03:00:00.000Z"));
    const takeover = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner02"),
      new Date("2026-09-03T03:16:00.001Z"),
    );
    assert.equal(takeover.decision, "takeover");
    assert.equal(takeover.attemptCount, 3);
    assert.equal(takeover.leaseOwner, "recovery:owner02");

    await assert.rejects(
      markPipelineWindowRecovery(db, {
        recoveryId: setup.registration.recovery.recovery_id,
        runKey: setup.runKey,
        leaseOwner: "recovery:owner01",
        expectedAttemptCount: 2,
        status: "FAILED_RETRYABLE",
        errorCode: "late_callback",
      }, new Date("2026-09-03T03:17:00.000Z")),
      /recovery_status_conflict/,
    );
    const row = await getPipelineWindow(db, setup.runKey);
    assert.equal(row.lease_owner, "recovery:owner02");
    assert.equal(row.attempt_count, 3);
  } finally {
    db.close();
  }
});

test("callbacks after lease expiry are rejected before any takeover", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner01"), new Date("2026-09-03T03:00:00.000Z"));
    await assert.rejects(
      markPipelineWindowRecovery(db, {
        recoveryId: setup.registration.recovery.recovery_id,
        runKey: setup.runKey,
        leaseOwner: "recovery:owner01",
        expectedAttemptCount: 2,
        status: "COMPLETED",
        latestReceiptKey: "receipts/late.json",
      }, new Date("2026-09-03T03:15:00.001Z")),
      /recovery_lease_expired/,
    );
    const row = await getPipelineWindow(db, setup.runKey);
    const recovery = await getPipelineWindowRecovery(db, setup.registration.recovery.recovery_id);
    assert.equal(row.status, "DISPATCHED");
    assert.equal(row.recovery_id, setup.registration.recovery.recovery_id);
    assert.equal(recovery.status, "ACTIVE");
  } finally {
    db.close();
  }
});

test("retryable recovery can be resumed, while blocked quality remains blocked", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner01"), new Date("2026-09-03T03:00:00.000Z"));
    await markPipelineWindowRecovery(db, {
      recoveryId: setup.registration.recovery.recovery_id,
      runKey: setup.runKey,
      leaseOwner: "recovery:owner01",
      expectedAttemptCount: 2,
      status: "FAILED_RETRYABLE",
      errorCode: "source_not_ready",
    }, new Date("2026-09-03T03:05:00.000Z"));
    const retry = await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner02"), new Date("2026-09-03T03:06:00.000Z"));
    assert.equal(retry.decision, "takeover");
    assert.equal(retry.attemptCount, 3);

    await markPipelineWindowRecovery(db, {
      recoveryId: setup.registration.recovery.recovery_id,
      runKey: setup.runKey,
      leaseOwner: "recovery:owner02",
      expectedAttemptCount: 3,
      status: "BLOCKED_QUALITY",
      errorCode: "quality_gate_blocked",
      sourceFingerprint: "fingerprint-old",
    }, new Date("2026-09-03T03:07:00.000Z"));
    const blocked = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner03", { sourceFingerprint: "fingerprint-new" }),
      new Date("2026-09-03T03:08:00.000Z"),
    );
    assert.equal(blocked.decision, "skip_blocked");
    assert.equal(blocked.recoveryStatus, "BLOCKED");
  } finally {
    db.close();
  }
});

test("a retryable row with a live lease cannot be reclaimed early", async () => {
  const db = await createDatabase();
  try {
    const setup = await completedWindow(db);
    db.database.prepare(
      "UPDATE pipeline_window SET status = 'FAILED_RETRYABLE', lease_owner = ?, lease_expires_at = ?, updated_at = ? WHERE run_key = ?",
    ).run(
      "normal:owner01",
      "2026-09-03T03:15:00.000Z",
      "2026-09-03T03:00:01.000Z",
      setup.runKey,
    );
    const row = await getPipelineWindow(db, setup.runKey);
    const registration = await registerPipelineWindowRecovery(
      db,
      registrationInput(setup.runKey, row, "recovery-20260903-live-retry", {
        planSha256: "e".repeat(64),
        scopeSha256: "f".repeat(64),
      }),
      new Date("2026-09-03T03:01:00.000Z"),
    );
    await assert.rejects(
      claimPipelineWindowRecovery(
        db,
        input(setup.runKey, "recovery:owner01", { recoveryId: registration.recovery.recovery_id }),
        new Date("2026-09-03T03:05:00.000Z"),
      ),
      /recovery_state_not_eligible/,
    );
    const takeover = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner02", { recoveryId: registration.recovery.recovery_id }),
      new Date("2026-09-03T03:16:00.001Z"),
    );
    assert.equal(takeover.decision, "acquired");
  } finally {
    db.close();
  }
});

test("ordinary claim and status cannot consume a recovery-bound window", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    const recoveryClaim = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner01"),
      new Date("2026-09-03T03:00:00.000Z"),
    );
    assert.equal(recoveryClaim.decision, "acquired");
    const ordinaryClaim = await claimPipelineWindow(db, {
      runKey: setup.runKey,
      windowDate: "2026-09-03",
      windowName: "evening",
      contractVersion: "v1",
      targetDate: "2026-09-03",
      leaseOwner: "normal:owner02",
    }, new Date("2026-09-03T03:01:00.000Z"));
    assert.equal(ordinaryClaim.decision, "skip_leased");
    await assert.rejects(
      markPipelineWindow(db, {
        runKey: setup.runKey,
        leaseOwner: "recovery:owner01",
        status: "RUNNING",
      }, new Date("2026-09-03T03:02:00.000Z")),
      /pipeline_window_status_conflict/,
    );
    const row = await getPipelineWindow(db, setup.runKey);
    assert.equal(row.recovery_id, setup.registration.recovery.recovery_id);
    assert.equal(row.status, "DISPATCHED");
  } finally {
    db.close();
  }
});

test("stale CAS rolls back both sides and leaves recovery unbound", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    db.database.prepare("UPDATE pipeline_window SET updated_at = ? WHERE run_key = ?").run(
      "2026-09-03T03:00:01.000Z",
      setup.runKey,
    );
    await assert.rejects(
      claimPipelineWindowRecovery(db, input(setup.runKey), new Date("2026-09-03T03:00:00.000Z")),
      /recovery_claim_conflict/,
    );
    const row = await getPipelineWindow(db, setup.runKey);
    const recovery = await getPipelineWindowRecovery(db, setup.registration.recovery.recovery_id);
    assert.equal(row.recovery_id, null);
    assert.equal(row.attempt_count, setup.row.attempt_count);
    assert.equal(recovery.status, "AUTHORIZED");
  } finally {
    db.close();
  }
});

test("mid-transaction failure rolls back the pipeline mutation", async () => {
  const db = await createDatabase({ failAtBatchIndex: 2 });
  try {
    const setup = await registerCompleted(db);
    await assert.rejects(
      claimPipelineWindowRecovery(db, input(setup.runKey), new Date("2026-09-03T03:00:00.000Z")),
      /injected_mid_transaction_failure/,
    );
    const row = await getPipelineWindow(db, setup.runKey);
    const recovery = await getPipelineWindowRecovery(db, setup.registration.recovery.recovery_id);
    assert.equal(row.recovery_id, null);
    assert.equal(row.status, "COMPLETED");
    assert.equal(recovery.status, "AUTHORIZED");
  } finally {
    db.close();
  }
});

test("invalid run keys and expired approvals are rejected", async () => {
  const db = await createDatabase();
  try {
    const setup = await completedWindow(db);
    await assert.rejects(
      registerPipelineWindowRecovery(db, registrationInput(
        "daily-market-data:2026-09-03:unknown:v1",
        setup.row,
        "recovery-invalid-window",
      )),
      /invalid_run_key/,
    );
    await assert.rejects(
      registerPipelineWindowRecovery(db, registrationInput(
        setup.runKey,
        setup.row,
        "recovery-invalid-supersede-id",
        { supersedesRecoveryId: 42 },
      )),
      /invalid_supersedes_recovery_id/,
    );
    const registration = await registerPipelineWindowRecovery(
      db,
      registrationInput(setup.runKey, setup.row, "recovery-expired", {
        planSha256: "c".repeat(64),
        expiresAt: "2026-09-03T02:30:00.000Z",
      }),
      new Date("2026-09-03T02:00:00.000Z"),
    );
    await assert.rejects(
      claimPipelineWindowRecovery(
        db,
        input(setup.runKey, "recovery:owner01", { recoveryId: registration.recovery.recovery_id }),
        new Date("2026-09-03T03:00:00.000Z"),
      ),
      /recovery_approval_expired/,
    );
  } finally {
    db.close();
  }
});

test("a new plan revision can be registered while an older authorization is still unclaimed", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    const revision = await registerPipelineWindowRecovery(
      db,
      registrationInput(setup.runKey, setup.row, "recovery-20260903-02", {
        planSha256: "c".repeat(64),
        scopeSha256: "d".repeat(64),
      }),
      new Date("2026-09-03T02:01:00.000Z"),
    );
    assert.equal(revision.decision, "registered");
    assert.equal(revision.recovery.status, "AUTHORIZED");

    const firstClaim = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner01"),
      new Date("2026-09-03T03:00:00.000Z"),
    );
    assert.equal(firstClaim.decision, "acquired");
    await assert.rejects(
      claimPipelineWindowRecovery(
        db,
        input(setup.runKey, "recovery:owner02", { recoveryId: revision.recovery.recovery_id }),
        new Date("2026-09-03T03:01:00.000Z"),
      ),
      /pipeline_window_recovery_bound/,
    );
  } finally {
    db.close();
  }
});

test("expired active archive requires a reviewed exact collector before publisher takeover", async () => {
  const db = await createDatabase();
  try {
    const { runKey, registration } = await registerCompleted(db);
    const id = registration.recovery.recovery_id;
    const owner = "github:12345";
    const claim = await claimPipelineWindowRecovery(db, input(runKey, owner, { githubRunId: "12345" }),
      new Date("2026-09-03T03:00:00Z"));
    await markPipelineWindowRecovery(db, { recoveryId: id, runKey, leaseOwner: owner,
      expectedAttemptCount: claim.attemptCount, status: "RUNNING", githubRunId: "12345" },
      new Date("2026-09-03T03:01:00Z"));
    const before = await getPipelineWindow(db, runKey);
    const next = registrationInput(runKey, before, "archive-replacement", {
      planKey: "archive-resume", planSha256: "c".repeat(64), scopeSha256: "d".repeat(64),
      reasonCode: "archive_publish_resume", approvalReference: "new-review",
      authorizedAt: "2026-09-03T04:00:00.000Z", expiresAt: "2026-09-06T00:00:00.000Z",
      supersedesRecoveryId: id, archiveResume: { previousPlanSha256: registration.recovery.plan_sha256, sourceRunId: "12345" },
    });
    const now = new Date("2026-09-05T00:01:00Z");
    await assert.rejects(registerPipelineWindowRecovery(db, next, new Date("2026-09-03T05:00:00Z")), /not_expired/);
    await assert.rejects(registerPipelineWindowRecovery(db, { ...next, archiveResume: undefined }, now), /review_required/);
    await assert.rejects(registerPipelineWindowRecovery(db, { ...next, expectedAttemptCount: 99 }, now), /state_conflict/);
    await assert.rejects(registerPipelineWindowRecovery(db, { ...next,
      archiveResume: { ...next.archiveResume, sourceRunId: "567" } }, now), /state_conflict/);
    assert.equal((await registerPipelineWindowRecovery(db, next, now)).decision, "superseded");
    assert.equal((await getPipelineWindowRecovery(db, id)).status, "REVOKED");
    const takeover = await claimPipelineWindowRecovery(db, input(runKey, "github-publish:678:1",
      { recoveryId: next.recoveryId }), now);
    assert.equal(takeover.attemptCount, claim.attemptCount + 1);
    assert.equal(takeover.decision, "acquired");
  } finally { db.close(); }
});

test("an expired PAUSED generation is atomically superseded before a replacement can claim", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    const oldId = setup.registration.recovery.recovery_id;
    const oldClaim = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner01"),
      new Date("2026-09-03T03:00:00.000Z"),
    );
    assert.equal(oldClaim.decision, "acquired");
    await markPipelineWindowRecovery(db, {
      recoveryId: oldId,
      runKey: setup.runKey,
      leaseOwner: "recovery:owner01",
      expectedAttemptCount: oldClaim.attemptCount,
      status: "FAILED_RETRYABLE",
      errorCode: "source_not_ready",
    }, new Date("2026-09-03T03:01:00.000Z"));
    const before = await getPipelineWindow(db, setup.runKey);
    const replacement = await registerPipelineWindowRecovery(
      db,
      registrationInput(setup.runKey, before, "recovery-20260903-replacement", {
        planKey: "repair-plan-20260903-v2",
        planSha256: "c".repeat(64),
        scopeSha256: "d".repeat(64),
        authorizedAt: "2026-09-05T00:00:00.000Z",
        expiresAt: "2026-09-06T23:59:59.000Z",
        supersedesRecoveryId: oldId,
      }),
      new Date("2026-09-05T00:01:00.000Z"),
    );
    assert.equal(replacement.decision, "superseded");
    assert.equal(replacement.supersededRecoveryId, oldId);
    assert.equal(replacement.recovery.status, "AUTHORIZED");
    const oldRecovery = await getPipelineWindowRecovery(db, oldId);
    assert.equal(oldRecovery.status, "REVOKED");
    const unbound = await getPipelineWindow(db, setup.runKey);
    assert.equal(unbound.recovery_id, null);
    assert.equal(unbound.status, "FAILED_RETRYABLE");
    assert.equal(unbound.attempt_count, before.attempt_count);
    assert.equal(unbound.updated_at, before.updated_at);

    const claimed = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner02", { recoveryId: replacement.recovery.recovery_id }),
      new Date("2026-09-05T00:02:00.000Z"),
    );
    assert.equal(claimed.decision, "acquired");
  } finally {
    db.close();
  }
});

test("expired archive conflicts require a new proof and approval, preserving the BLOCKED generation", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    const oldId = setup.registration.recovery.recovery_id;
    const claimed = await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner01"), new Date("2026-09-03T03:00:00Z"));
    await markPipelineWindowRecovery(db, {
      recoveryId: oldId, runKey: setup.runKey, leaseOwner: "recovery:owner01",
      expectedAttemptCount: claimed.attemptCount, status: "BLOCKED_QUALITY",
      errorCode: "live_recovery_archive_read_invalid",
    }, new Date("2026-09-03T03:01:00Z"));
    const before = await getPipelineWindow(db, setup.runKey);
    const old = await getPipelineWindowRecovery(db, oldId);
    const replacement = registrationInput(setup.runKey, before, "recovery-archive-rebind", {
      planSha256: "c".repeat(64), scopeSha256: "d".repeat(64),
      reasonCode: "archive_projection_rebound", approvalReference: "new-explicit-approval",
      authorizedAt: "2026-09-05T00:00:00Z", expiresAt: "2026-09-06T00:00:00Z",
      supersedesRecoveryId: oldId,
      archiveProjectionRebind: { previousPlanSha256: old.plan_sha256, previousSourceFingerprint: "e".repeat(64), nextSourceFingerprint: "f".repeat(64) },
    });
    const now = new Date("2026-09-05T00:01:00Z");
    await assert.rejects(registerPipelineWindowRecovery(db, {
      ...replacement, authorizedAt: "2026-09-03T04:00:00Z",
    }, new Date("2026-09-03T05:00:00Z")), /superseded_recovery_not_expired/);
    db.prepare("UPDATE pipeline_window SET last_error_code = ? WHERE run_key = ?").bind("qa_failed", setup.runKey).run();
    await assert.rejects(registerPipelineWindowRecovery(db, replacement, now), /recovery_supersede_state_conflict/);
    db.prepare("UPDATE pipeline_window SET last_error_code = ? WHERE run_key = ?").bind(before.last_error_code, setup.runKey).run();
    for (const overrides of [
      { archiveProjectionRebind: undefined },
      { approvalReference: old.approval_reference },
      { expectedAttemptCount: before.attempt_count + 1 },
      { archiveProjectionRebind: { ...replacement.archiveProjectionRebind, nextSourceFingerprint: "e".repeat(64) } },
    ]) await assert.rejects(registerPipelineWindowRecovery(db, { ...replacement, ...overrides }, now));
    db.failAtBatchIndex = 4;
    await assert.rejects(registerPipelineWindowRecovery(db, replacement, now));
    db.failAtBatchIndex = undefined;
    assert.deepEqual(await getPipelineWindow(db, setup.runKey), before);
    assert.deepEqual(await getPipelineWindowRecovery(db, oldId), old);
    const result = await registerPipelineWindowRecovery(db, replacement, now);
    assert.equal(result.decision, "superseded");
    assert.ok(result.rowsWritten <= 3);
    assert.deepEqual(await getPipelineWindowRecovery(db, oldId), old);
    const next = await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner02", { recoveryId: replacement.recoveryId }), now);
    assert.equal(next.decision, "acquired");
    await assert.rejects(markPipelineWindowRecovery(db, {
      recoveryId: oldId, runKey: setup.runKey, leaseOwner: "recovery:owner01",
      expectedAttemptCount: claimed.attemptCount, status: "FAILED_RETRYABLE",
    }, now));
  } finally { db.close(); }
});

test("supersede CAS conflict and mid-transaction failure leave the old generation intact", async () => {
  const db = await createDatabase();
  try {
    const setup = await registerCompleted(db);
    const oldId = setup.registration.recovery.recovery_id;
    const oldClaim = await claimPipelineWindowRecovery(
      db,
      input(setup.runKey, "recovery:owner01"),
      new Date("2026-09-03T03:00:00.000Z"),
    );
    await markPipelineWindowRecovery(db, {
      recoveryId: oldId,
      runKey: setup.runKey,
      leaseOwner: "recovery:owner01",
      expectedAttemptCount: oldClaim.attemptCount,
      status: "FAILED_RETRYABLE",
      errorCode: "source_not_ready",
    }, new Date("2026-09-03T03:01:00.000Z"));
    const before = await getPipelineWindow(db, setup.runKey);
    await assert.rejects(
      registerPipelineWindowRecovery(db, registrationInput(setup.runKey, before, "recovery-20260903-cas", {
        planSha256: "c".repeat(64),
        scopeSha256: "d".repeat(64),
        expectedAttemptCount: before.attempt_count + 1,
        supersedesRecoveryId: oldId,
        authorizedAt: "2026-09-05T00:00:00.000Z",
        expiresAt: "2026-09-06T23:59:59.000Z",
      }), new Date("2026-09-05T00:01:00.000Z")),
      /recovery_supersede_state_conflict/,
    );
    assert.equal((await getPipelineWindowRecovery(db, oldId)).status, "PAUSED");

    db.failAtBatchIndex = 4;
    await assert.rejects(
      registerPipelineWindowRecovery(db, registrationInput(setup.runKey, before, "recovery-20260903-atomic-failure", {
        planSha256: "e".repeat(64),
        scopeSha256: "f".repeat(64),
        supersedesRecoveryId: oldId,
        authorizedAt: "2026-09-05T00:00:00.000Z",
        expiresAt: "2026-09-06T23:59:59.000Z",
      }), new Date("2026-09-05T00:01:00.000Z")),
      /injected_mid_transaction_failure/,
    );
    const afterFailure = await getPipelineWindow(db, setup.runKey);
    assert.equal(afterFailure.recovery_id, oldId);
    assert.equal((await getPipelineWindowRecovery(db, oldId)).status, "PAUSED");
    assert.equal(await getPipelineWindowRecovery(db, "recovery-20260903-atomic-failure"), null);
  } finally {
    db.close();
  }
});

test("HTTP archive resume binds old plan, recipe and expired collector before releasing the lease", async () => {
  const worker = (await import(new URL("../dist/server/index.js", import.meta.url).href)).default;
  const db = await createDatabase();
  const env = { DB: db, RAW_BUCKET: new MemoryR2(), INGEST_API_KEY: "test-key", PIPELINE_RECOVERY_ENABLED: "1",
    ASSETS: { fetch: async () => new Response("", { status: 404 }) } };
  const hash = s => sha256Hex(new TextEncoder().encode(s));
  const post = async (plan, row, extra = {}) => {
    const base = { ...plan };
    delete base.planHash;
    const planSha256 = await hash(canonicalJson(base));
    const planJson = JSON.stringify({ ...base, planHash: planSha256 });
    const body = registrationInput(plan.runKey, row, plan.recoveryId, {
      planJson, planKey: undefined, planSha256, scopeSha256: await hash(planJson), ...extra });
    return worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", {
      method: "POST", headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" },
      body: JSON.stringify(body) }), env, { waitUntil() {}, passThroughOnException() {} });
  };
  try {
    const { runKey, row } = await completedWindow(db);
    const first = (await recoveryPlanFixture(runKey)).plan;
    first.requiredStages = ["dashboard","publish"];
    const recipe = { contract: "flow-r2-rolling-source-v1", producerBuildSha: await hash("a".repeat(40)) };
    first.budgetManifest.archiveRollingSource = recipe;
    assert.equal((await post(first, row)).status, 201);
    const old = await getPipelineWindowRecovery(db, first.recoveryId);
    const leaseOwner = "github:12345";
    const claim = await claimPipelineWindowRecovery(db, input(runKey, leaseOwner, { githubRunId: "12345" }),
      new Date("2026-09-03T03:00:00Z"));
    await markPipelineWindowRecovery(db, { recoveryId: first.recoveryId, runKey, leaseOwner,
      expectedAttemptCount: claim.attemptCount, status: "RUNNING" }, new Date("2026-09-03T03:01:00Z"));
    const pending = await getPipelineWindow(db, runKey);
    const next = (await recoveryPlanFixture(runKey,"archive-resume-http")).plan;
    next.requiredStages = first.requiredStages;
    const source = { evidenceContract: "flow-archive-publish-resume-v1", previousRecoveryId: first.recoveryId,
      previousPlanSha256: old.plan_sha256, sourceRunId: "12345", producerCommit: "a".repeat(40),
      artifactName: "market-data-recovery-source-12345", artifactSha256: "c".repeat(64),
      artifactId: 123, artifactBytes: 100, expectedAttemptCount: claim.attemptCount,
      sourceFingerprint: await hash(canonicalJson(recipe)) };
    next.budgetManifest = { archiveRollingSource: recipe, publishSource: source,
      accountAdmission: { contractVersion: "flow-recovery-account-admission-v1" } };
    const review = { reasonCode: "archive_publish_resume", supersedesRecoveryId: first.recoveryId,
      approvalReference: "second-approval", authorizedAt: new Date(Date.now()-1000).toISOString(),
      expiresAt: new Date(Date.now()+60000).toISOString() };
    assert.equal((await post(next,pending,{ ...review, archiveResume: {} })).status,422);
    const changed = structuredClone(next);
    changed.budgetManifest.archiveRollingSource.activeReleaseId = "not-approved";
    assert.equal((await post(changed,pending,review)).status,409);
    const ok = await post(next,pending,review);
    assert.equal(ok.status,200,JSON.stringify(await ok.json()));
  } finally { db.close(); }
});

test("HTTP registration derives archive proof and never trusts a client fingerprint", async () => {
  const worker = (await import(new URL("../dist/server/index.js", import.meta.url).href)).default;
  const db = await createDatabase();
  const bucket = new MemoryR2();
  const context = { waitUntil() {}, passThroughOnException() {} };
  const env = { DB: db, RAW_BUCKET: bucket, INGEST_API_KEY: "test-key", PIPELINE_RECOVERY_ENABLED: "1", ASSETS: { fetch: async () => new Response("", { status: 404 }) } };
  const post = body => worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", { method: "POST", headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" }, body: JSON.stringify(body) }), env, context);
  const encode = async base => {
    delete base.planHash;
    const planSha256 = await sha256Hex(new TextEncoder().encode(canonicalJson(base)));
    const planJson = JSON.stringify({ ...base, planHash: planSha256 });
    return { planJson, planSha256, scopeSha256: await sha256Hex(new TextEncoder().encode(planJson)) };
  };
  try {
    const setup = await completedWindow(db);
    const base = (await recoveryPlanFixture(setup.runKey)).plan;
    base.requiredStages = ["dashboard", "publish"];
    base.budgetManifest.archivePhase0Source = {
      contract: "flow-phase0-archive-source-v1", calendar: { dates: ["2026-09-03"] },
      files: [
        { path: "normalized.csv", objectKey: `market-data/normalized/sse/margin_security_daily/2026-09-03/${"a".repeat(64)}/data.csv`, sha256: "b".repeat(64), bytes: 20 },
        { path: "nav.csv", objectKey: `market-data/normalized/sse/etf_nav/2026-09-03/${"a".repeat(64)}/data.csv`, sha256: "b".repeat(64), bytes: 20 },
        { path: "market.csv", objectKey: `market-data/normalized/sse/margin_market_daily/2026-09-01_2026-09-03/${"a".repeat(64)}/data.csv`, sha256: "b".repeat(64), bytes: 20 },
      ],
    };
    const oldPlan = await encode(base);
    const oldInput = registrationInput(setup.runKey, setup.row, base.recoveryId, { ...oldPlan, planKey: undefined });
    const registered = await post(oldInput);
    assert.equal(registered.status, 201, JSON.stringify(await registered.json()));
    const claimed = await claimPipelineWindowRecovery(db, input(setup.runKey, "recovery:owner01"), new Date("2026-09-03T03:00:00Z"));
    await markPipelineWindowRecovery(db, { recoveryId: base.recoveryId, runKey: setup.runKey, leaseOwner: "recovery:owner01", expectedAttemptCount: claimed.attemptCount, status: "BLOCKED_QUALITY", errorCode: "live_recovery_archive_read_invalid" }, new Date("2026-09-03T03:01:00Z"));
    const before = await getPipelineWindowRecovery(db, base.recoveryId);
    const row = await getPipelineWindow(db, setup.runKey);
    const nextBase = structuredClone(base);
    nextBase.recoveryId = "recovery-http-rebind";
    nextBase.artifactRoot = `.recovery/${nextBase.recoveryId}`;
    nextBase.stateDir = `${nextBase.artifactRoot}/state`;
    for (const file of nextBase.budgetManifest.archivePhase0Source.files) file.sha256 = "c".repeat(64);
    const next = registrationInput(setup.runKey, row, nextBase.recoveryId, {
      ...await encode(nextBase), planKey: undefined, supersedesRecoveryId: base.recoveryId,
      reasonCode: "archive_projection_rebound", approvalReference: "new-explicit-approval",
      authorizedAt: new Date(Date.now() - 1000).toISOString(), expiresAt: new Date(Date.now() + 60_000).toISOString(),
    });
    const forged = await post({ ...next, archiveProjectionRebind: { nextSourceFingerprint: "d".repeat(64) } });
    assert.equal(forged.status, 422);
    assert.equal(bucket.putCount, 1);
    const invalidBase = structuredClone(nextBase);
    invalidBase.maxRequests++;
    const invalid = await post({ ...next, ...await encode(invalidBase) });
    assert.equal(invalid.status, 409);
    assert.equal(bucket.putCount, 1);
    const accepted = await post(next);
    assert.equal(accepted.status, 200, JSON.stringify(await accepted.json()));
    assert.equal(bucket.putCount, 2);
    assert.deepEqual(await getPipelineWindowRecovery(db, base.recoveryId), before);
    assert.equal((await post(next)).status, 200);
    assert.equal(bucket.putCount, 2);
  } finally { db.close(); }
});

test("HTTP administrator transport review reauthorizes exact inputs atomically without rewriting history", async () => {
  const worker = (await import(new URL("../dist/server/index.js", import.meta.url).href)).default;
  const db = await createDatabase();
  const bucket = new MemoryR2();
  const context = { waitUntil() {}, passThroughOnException() {} };
  const env = { DB: db, RAW_BUCKET: bucket, INGEST_API_KEY: "test-key", PIPELINE_RECOVERY_ENABLED: "1", ASSETS: { fetch: async () => new Response("", { status: 404 }) } };
  const post = (body, overrides = {}, auth = "test-key") => worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", { method: "POST", headers: { Authorization: `Bearer ${auth}`, "Content-Type": "application/json" }, body: JSON.stringify(body) }), { ...env, ...overrides }, context);
  const encode = async base => {
    const unsigned = structuredClone(base); delete unsigned.planHash;
    const planSha256 = await sha256Hex(new TextEncoder().encode(canonicalJson(unsigned)));
    const planJson = JSON.stringify({ ...unsigned, planHash: planSha256 });
    return { planJson, planSha256, scopeSha256: await sha256Hex(new TextEncoder().encode(planJson)) };
  };
  try {
    const setup = await completedWindow(db);
    const base = (await recoveryPlanFixture(setup.runKey)).plan;
    base.requiredStages = ["dashboard", "publish"];
    base.budgetManifest = { fixedCommit: "a".repeat(40), resourceEstimate: { workerRequests: 300 },
      archivePhase0Source: { contract: "flow-phase0-archive-source-v1", calendar: { dates: ["2026-09-03"] },
        files: [{ path: "raw.csv", objectKey: `market-data/raw/sse/etf_scale/2026-09-03/${"a".repeat(64)}.csv`, sha256: "a".repeat(64), bytes: 20 }] } };
    const oldExpiry = new Date(Date.now() + 60_000).toISOString();
    assert.equal((await post(registrationInput(setup.runKey, setup.row, base.recoveryId, {
      ...await encode(base), planKey: undefined, expiresAt: oldExpiry,
    }))).status, 201);
    const owner = "recovery:owner01";
    const claim = await claimPipelineWindowRecovery(db, input(setup.runKey, owner, { githubRunId: "12345" }), new Date());
    await markPipelineWindowRecovery(db, { recoveryId: base.recoveryId, runKey: setup.runKey, leaseOwner: owner,
      expectedAttemptCount: claim.attemptCount, status: "BLOCKED_QUALITY", errorCode: "live_recovery_failed", githubRunId: "12345" }, new Date());
    const before = await getPipelineWindowRecovery(db, base.recoveryId);
    const row = await getPipelineWindow(db, setup.runKey);
    // A reviewed terminal BLOCKED generation cannot execute, even while its
    // old approval has time left. No artificial expiry wait is necessary.
    assert.ok(Date.parse(oldExpiry) > Date.now());
    const reviewedAt = new Date(Date.parse(row.updated_at) + 1).toISOString();
    const authorizedAt = reviewedAt;
    const failure = { schemaVersion: 1, status: "BLOCKED_QUALITY", errorCode: "live_recovery_failed",
      detail: "request_unavailable", measuredAt: row.updated_at };
    const failureBytes = new TextEncoder().encode(JSON.stringify(failure));
    const nextBase = structuredClone(base);
    nextBase.recoveryId = "recovery-http-transport-review";
    nextBase.artifactRoot = `.recovery/${nextBase.recoveryId}`;
    nextBase.stateDir = `${nextBase.artifactRoot}/state`;
    nextBase.budgetManifest.fixedCommit = "b".repeat(40);
    nextBase.budgetManifest.transportFailureReview = { contract: "flow-transport-failure-review-v1", review: "administrator_reviewed",
      recoveryId: base.recoveryId, runKey: setup.runKey, attemptCount: row.attempt_count, githubRunId: "12345", producerCommit: "a".repeat(40),
      failureArtifactId: "98765", failureArtifactSha256: "d".repeat(64), failureFileSha256: await sha256Hex(failureBytes),
      failureFileBase64: Buffer.from(failureBytes).toString("base64"), approvalReference: "explicit-reviewed-reapproval", reviewedAt };
    const request = async plan => registrationInput(setup.runKey, row, plan.recoveryId, { ...await encode(plan), planKey: undefined,
      reasonCode: "transport_failure_reapproved", approvalReference: "explicit-reviewed-reapproval", authorizedAt,
      expiresAt: new Date(Date.now() + 60_000).toISOString(), supersedesRecoveryId: base.recoveryId });
    assert.equal((await post(await request(nextBase), {}, "wrong-key")).status, 401);
    assert.equal((await post(await request(nextBase), { PIPELINE_RECOVERY_ENABLED: "0" })).status, 404);
    assert.equal((await post({ ...await request(nextBase), transportFailureReapproval: {} })).status, 422);
    for (const mutate of [
      p => { p.maxRequests++; },
      p => { p.budgetManifest.archivePhase0Source.files[0].sha256 = "f".repeat(64); },
      p => { p.budgetManifest.resourceEstimate.workerRequests++; },
      p => { p.budgetManifest.transportFailureReview.githubRunId = "99999"; },
      p => { p.budgetManifest.transportFailureReview.attemptCount++; },
      p => { p.budgetManifest.transportFailureReview.producerCommit = "c".repeat(40); },
      p => { p.budgetManifest.transportFailureReview.failureFileSha256 = "e".repeat(64); },
      p => { p.budgetManifest.transportFailureReview.reviewedAt = before.created_at; },
      p => { p.budgetManifest.transportFailureReview.extra = "not-allowed"; },
    ]) {
      const invalid = structuredClone(nextBase); mutate(invalid);
      assert.equal((await post(await request(invalid))).status, 409);
      assert.deepEqual(await getPipelineWindow(db, setup.runKey), row);
      assert.equal(bucket.putCount, 1);
    }
    // A genuine hash/QA diagnostic cannot be relabelled as transport failure,
    // even if an administrator supplies a matching digest for those bytes.
    const invalid = structuredClone(nextBase);
    const qualityBytes = new TextEncoder().encode(JSON.stringify({ ...failure, detail: "archive_object_hash_mismatch" }));
    invalid.budgetManifest.transportFailureReview.failureFileBase64 = Buffer.from(qualityBytes).toString("base64");
    invalid.budgetManifest.transportFailureReview.failureFileSha256 = await sha256Hex(qualityBytes);
    assert.equal((await post(await request(invalid))).status, 409);
    const next = await request(nextBase);
    assert.equal((await post({ ...next, expectedAttemptCount: next.expectedAttemptCount + 1 })).status, 409);
    assert.equal((await post({ ...next, expectedUpdatedAt: "2026-09-03T00:00:00.000Z" })).status, 409);
    db.beforeBatch = () => db.database.prepare("UPDATE pipeline_window SET lease_owner = ? WHERE run_key = ?")
      .run("concurrent:owner", setup.runKey);
    assert.equal((await post(next)).status, 409);
    assert.equal((await getPipelineWindow(db, setup.runKey)).lease_owner, "concurrent:owner");
    assert.deepEqual(await getPipelineWindowRecovery(db, base.recoveryId), before);
    assert.equal(await getPipelineWindowRecovery(db, nextBase.recoveryId), null);
    db.database.prepare("UPDATE pipeline_window SET lease_owner = NULL WHERE run_key = ?").run(setup.runKey);
    db.failAtBatchIndex = 4;
    assert.equal((await post(next)).status, 503);
    assert.deepEqual(await getPipelineWindow(db, setup.runKey), row);
    assert.deepEqual(await getPipelineWindowRecovery(db, base.recoveryId), before);
    assert.equal(await getPipelineWindowRecovery(db, nextBase.recoveryId), null);
    db.failAtBatchIndex = null;
    const accepted = await post(next);
    assert.equal(accepted.status, 200, JSON.stringify(await accepted.clone().json()));
    const result = await accepted.json();
    assert.ok(result.rowsWritten > 0 && result.rowsWritten <= 10);
    const after = await getPipelineWindow(db, setup.runKey);
    assert.equal(after.status, "FAILED_RETRYABLE");
    assert.equal(after.attempt_count, row.attempt_count);
    assert.equal(after.lease_owner, null);
    assert.equal(after.target_date, row.target_date);
    assert.deepEqual(await getPipelineWindowRecovery(db, base.recoveryId), before);
    assert.equal((await getPipelineWindowRecovery(db, nextBase.recoveryId)).status, "AUTHORIZED");
    assert.equal((await post(next)).status, 200);
    const newClaim = await claimPipelineWindowRecovery(db, input(setup.runKey, "reviewed:newowner", {
      recoveryId: nextBase.recoveryId, githubRunId: "56789",
    }), new Date());
    assert.equal(newClaim.decision, "acquired");
    assert.equal(newClaim.attemptCount, row.attempt_count + 1);
    assert.equal((await post(next)).status, 200);
    assert.equal((await getPipelineWindow(db, setup.runKey)).github_run_id, "56789");
    assert.equal((await post({ ...next, supersedesRecoveryId: "different-old-recovery" })).status, 409);
    assert.equal((await post({ ...next, approvalReference: "different-approval" })).status, 409);
    await assert.rejects(markPipelineWindowRecovery(db, { recoveryId: base.recoveryId, runKey: setup.runKey,
      leaseOwner: owner, expectedAttemptCount: row.attempt_count, status: "FAILED_RETRYABLE" }), /recovery_status_conflict/);
  } finally { db.close(); }
});

test("recovery routes fail closed when disabled and require existing authentication", async () => {
  const workerUrl = new URL("../dist/server/index.js", import.meta.url);
  workerUrl.searchParams.set("pipeline-window-recovery-test", String(process.pid) + "-" + String(Date.now()));
  const loadedWorker = await import(workerUrl.href);
  const worker = loadedWorker.default;
  const makeRequest = () => new Request("http://localhost/api/v1/admin/pipeline-window/recovery", {
    method: "POST",
    body: "{}",
    headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" },
  });
  const context = { waitUntil() {}, passThroughOnException() {} };
  const disabled = await worker.fetch(makeRequest(), {
    INGEST_API_KEY: "test-key",
    PIPELINE_RECOVERY_ENABLED: "0",
    ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
  }, context);
  assert.equal(disabled.status, 404);

  const unauthenticated = await worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", {
    method: "POST",
    body: "{}",
    headers: { "Content-Type": "application/json" },
  }), {
    INGEST_API_KEY: "test-key",
    PIPELINE_RECOVERY_ENABLED: "1",
    ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
  }, context);
  assert.equal(unauthenticated.status, 401);

  const db = await createDatabase();
  try {
    const setup = await completedWindow(db);
    const bucket = new MemoryR2();
    const plan = await recoveryPlanFixture(setup.runKey);
    const recoveryBody = registrationInput(setup.runKey, setup.row, "recovery-20260903-01", {
      planKey: undefined,
      planSha256: plan.planSha256,
      scopeSha256: plan.scopeSha256,
      planJson: plan.planJson,
      authorizedAt: new Date(Date.now() - 1_000).toISOString(),
      expiresAt: new Date(Date.now() + 5 * 60_000).toISOString(),
    });
    const registerResponse = await worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", {
      method: "POST",
      body: JSON.stringify(recoveryBody),
      headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" },
    }), {
      DB: db,
      RAW_BUCKET: bucket,
      INGEST_API_KEY: "test-key",
      PIPELINE_RECOVERY_ENABLED: "1",
      ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
    }, context);
    assert.equal(registerResponse.status, 201);
    const registered = await registerResponse.json();
    assert.equal(registered.planKey, plan.planKey);
    assert.equal(registered.planStorageDecision, "stored");
    assert.equal(bucket.putCount, 1);

    const repeatResponse = await worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", {
      method: "POST",
      body: JSON.stringify(recoveryBody),
      headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" },
    }), {
      DB: db,
      RAW_BUCKET: bucket,
      INGEST_API_KEY: "test-key",
      PIPELINE_RECOVERY_ENABLED: "1",
      ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
    }, context);
    assert.equal(repeatResponse.status, 200);
    const repeated = await repeatResponse.json();
    assert.equal(repeated.decision, "already_registered");
    assert.equal(repeated.planStorageDecision, "already_stored");
    assert.equal(bucket.putCount, 1);

    const planResponse = await worker.fetch(new Request(
      `http://localhost/api/v1/admin/pipeline-window/recovery/plan?recoveryId=${recoveryBody.recoveryId}`,
      { headers: { Authorization: "Bearer test-key" } },
    ), {
      DB: db,
      RAW_BUCKET: bucket,
      INGEST_API_KEY: "test-key",
      PIPELINE_RECOVERY_ENABLED: "1",
      ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
    }, context);
    assert.equal(planResponse.status, 200);
    const readBack = await planResponse.json();
    assert.equal(readBack.plan.planHash, plan.planSha256);
    assert.equal(readBack.scopeSha256, plan.scopeSha256);

    const claimResponse = await worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery/claim", {
      method: "POST",
      body: JSON.stringify({
        recoveryId: recoveryBody.recoveryId,
        runKey: setup.runKey,
        leaseOwner: "recovery:owner01",
      }),
      headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" },
    }), {
      DB: db,
      RAW_BUCKET: bucket,
      INGEST_API_KEY: "test-key",
      PIPELINE_RECOVERY_ENABLED: "1",
      ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
    }, context);
    assert.equal(claimResponse.status, 200);
    assert.equal((await claimResponse.json()).decision, "acquired");
  } finally {
    db.close();
  }
});

test("recovery registration rejects invalid bytes and conflicting R2 metadata before D1 authorization", async () => {
  const workerUrl = new URL("../dist/server/index.js", import.meta.url);
  workerUrl.searchParams.set("pipeline-window-recovery-plan-test", String(process.pid) + "-" + String(Date.now()));
  const worker = (await import(workerUrl.href)).default;
  const context = { waitUntil() {}, passThroughOnException() {} };
  const db = await createDatabase();
  try {
    const setup = await completedWindow(db);
    const plan = await recoveryPlanFixture(setup.runKey, "recovery-invalid-plan");
    const bucket = new MemoryR2();
    const body = registrationInput(setup.runKey, setup.row, "recovery-invalid-plan", {
      planKey: undefined,
      planSha256: plan.planSha256,
      scopeSha256: plan.scopeSha256,
      planJson: plan.planJson + " ",
      authorizedAt: new Date(Date.now() - 1_000).toISOString(),
      expiresAt: new Date(Date.now() + 5 * 60_000).toISOString(),
    });
    const invalid = await worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", {
      method: "POST",
      body: JSON.stringify(body),
      headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" },
    }), {
      DB: db,
      RAW_BUCKET: bucket,
      INGEST_API_KEY: "test-key",
      PIPELINE_RECOVERY_ENABLED: "1",
      ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
    }, context);
    assert.equal(invalid.status, 422);
    assert.equal((await invalid.json()).error, "plan_object_sha256_mismatch");
    assert.equal(bucket.putCount, 0);
    assert.equal(await getPipelineWindowRecovery(db, body.recoveryId), null);

    bucket.seed(plan.planKey, new TextEncoder().encode(plan.planJson), {
      sha256: plan.scopeSha256,
      recoveryId: body.recoveryId,
      runKey: setup.runKey,
      planSha256: "f".repeat(64),
    });
    body.planJson = plan.planJson;
    const conflict = await worker.fetch(new Request("http://localhost/api/v1/admin/pipeline-window/recovery", {
      method: "POST",
      body: JSON.stringify(body),
      headers: { Authorization: "Bearer test-key", "Content-Type": "application/json" },
    }), {
      DB: db,
      RAW_BUCKET: bucket,
      INGEST_API_KEY: "test-key",
      PIPELINE_RECOVERY_ENABLED: "1",
      ASSETS: { fetch: async () => new Response("Not found", { status: 404 }) },
    }, context);
    assert.equal(conflict.status, 409);
    assert.equal((await conflict.json()).error, "plan_object_not_verified");
    assert.equal(await getPipelineWindowRecovery(db, body.recoveryId), null);
  } finally {
    db.close();
  }
});

test("manual recovery-plan workflow can only register and verify one immutable plan", async () => {
  const workflow = await readFile(new URL("../../.github/workflows/register-recovery-plan.yml", import.meta.url), "utf8");
  assert.match(workflow, /workflow_dispatch:/);
  assert.match(workflow, /Register plan through the audited control plane/);
  assert.match(workflow, /supersedes_recovery_id/);
  assert.match(workflow, /supersedesRecoveryId/);
  assert.match(workflow, /recovery\/plan\?recoveryId=/);
  // jq -n has no input object: every envelope property must explicitly
  // reference its --arg/--rawfile variable. Naked object shorthand silently
  // serializes nulls and makes the control-plane request fail closed.
  assert.match(workflow, /\{recoveryId:\$recoveryId, runKey:\$runKey, planSha256:\$planSha256, scopeSha256:\$scopeSha256/);
  assert.doesNotMatch(workflow, /\{recoveryId, runKey, planSha256, scopeSha256, planJson,/);
  assert.doesNotMatch(workflow, /^\s+schedule:/m);
  assert.doesNotMatch(workflow, /repository_dispatch|workflow_run|actions:\s*write|gh workflow run|market-data-(?:collect|publish|watchdog)\.yml/);
});
