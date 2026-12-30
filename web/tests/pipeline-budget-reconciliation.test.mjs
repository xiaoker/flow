import test from "node:test";
import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import { readFileSync } from "node:fs";
import { webcrypto } from "node:crypto";
import { BUDGET_SCOPE, DIMENSIONS, sharedBudgetRequest, transitionSharedBudget } from "../app/lib/pipeline-shared-budget.ts";
globalThis.crypto ??= webcrypto;
const now = new Date("2026-10-13T02:00:00Z");
const units = ["rows", "rows", "requests", "minutes", "bytes", "operations", "operations"];
const caps = Object.fromEntries(DIMENSIONS.map(d => [d, 10000]));
const evidence = () => Object.fromEntries(DIMENSIONS.map((d, i) => [d, { value: 10, unit: units[i], basis: "measured", scope: "account", measuredAt: now.toISOString() }]));
const payload = () => ({ operation: "account_reconcile", operationId: "a".repeat(64), expectedRevision: null,
  dryRun: true, evidence: evidence(), evidenceReference: `official-usage-sha256:${"d".repeat(64)}` });
function fixture(options = {}) {
  const db = new DatabaseSync(":memory:");
  db.exec(readFileSync(new URL("../drizzle/0015_shared_budget_account.sql", import.meta.url), "utf8"));
  const sqls = [];
  const adapter = { withSession() { return this; }, prepare(sql) {
    assert(!/DELETE|DROP|REPLACE|pipeline_window/.test(sql)); sqls.push(sql);
    return { bind(...args) { return { async all() {
      if (options.fail) throw new Error("fixture storage failure");
      return { results: db.prepare(sql).all(...args), meta: options.unknownMeta ? {} : { rows_read: 1, rows_written: /^(UPDATE|INSERT)/.test(sql) ? 1 : 0 } };
    } }; } };
  } };
  return { db, sqls, diagnostic: () => sharedBudgetRequest(new Request(
    "https://flow.xiaoker.com/api/v1/admin/pipeline-window/budget?operation=diagnostic_summary",
    { headers: { Authorization: "Bearer test-key" } }), { DB: adapter, INGEST_API_KEY: "test-key" }, () => options.clock?.() ?? now, caps),
    call: (p, token = "test-key", limits = caps) => sharedBudgetRequest(new Request("https://flow.xiaoker.com/api/v1/admin/pipeline-window/budget", {
    method: "POST", headers: { Authorization: `Bearer ${token}` }, body: JSON.stringify(p) }),
    { DB: adapter, INGEST_API_KEY: "test-key" }, () => options.clock?.() ?? now, limits ?? undefined),
    row: () => db.prepare("SELECT * FROM pipeline_budget_account WHERE scope=?").get(BUDGET_SCOPE) };
}
test("reconciliation dry-run authenticates, stays read-only, and rejects unknown/stale evidence", async () => {
  const f = fixture();
  assert.equal((await f.call(payload(), "wrong")).status, 401);
  assert.equal(f.sqls.length, 0);
  const reply = await (await f.call(payload())).json();
  assert.equal(reply.decision, "account_reconciliation_prepared");
  assert.equal(reply.executionAllowed, false); assert.equal(reply.rowsWritten, 0);
  assert.equal(f.row(), undefined);
  for (const mutate of [p => { p.evidence.d1RowsRead.value = null; },
    p => { p.evidence.d1RowsRead.basis = "estimated"; },
    p => { p.evidence.workerRequests.measuredAt = "2026-10-12T02:00:00Z"; },
    p => { p.evidence.workerRequests.scope = "task"; },
    p => { p.evidence.workerRequests.measuredAt = "2026-10-14T02:00:00Z"; },
    p => { p.caps = caps; }, p => { delete p.dryRun; }]) {
    const p = payload(); mutate(p); assert.notEqual((await f.call(p)).status, 200);
  }
  assert.equal((await f.call(payload(), "test-key", { ...caps, r2ClassB: null })).status, 409);
  assert.equal(f.row(), undefined); f.db.close();
});

function periodPayload(at = now, cycleStart = "2026-09-16T00:00:00.000Z", cycleEnd = "2026-10-16T00:00:00.000Z") {
  const p = payload(); p.evidenceContract = "flow-account-evidence-v2";
  const day = new Date(at); day.setUTCHours(0, 0, 0, 0);
  const month = new Date(day); month.setUTCDate(1);
  const monthEnd = new Date(month); monthEnd.setUTCMonth(monthEnd.getUTCMonth() + 1);
  for (const d of DIMENSIONS) {
    const m = p.evidence[d]; m.measuredAt = at.toISOString(); m.precision = "exact";
    m.period = d === "r2Bytes" ? { kind: "instant", start: m.measuredAt, end: m.measuredAt }
      : d === "actionsMinutes" ? { kind: "calendar_month", start: month.toISOString(), end: monthEnd.toISOString() }
      : ["r2ClassA", "r2ClassB"].includes(d) ? { kind: "billing_cycle", start: cycleStart, end: cycleEnd }
      : { kind: "utc_day", start: day.toISOString(), end: new Date(day.getTime() + 86400000).toISOString() };
  }
  return p;
}

function boundedPayload() {
  const p = periodPayload(); p.evidenceContract = "flow-account-evidence-v3";
  for (const d of DIMENSIONS) Object.assign(p.evidence[d], {
    value: 100, lowerBound: 10, basis: "estimated", precision: "conservative_upper", boundReference: p.evidenceReference,
  });
  return p;
}

test("proved usage upper bounds admit only costs fitting the remaining lower bound", async () => {
  const f = fixture(); const p = boundedPayload();
  p.evidence.actionsMinutes = periodPayload().evidence.actionsMinutes;
  const prepared = await (await f.call(p)).json();
  assert.equal(prepared.decision, "account_reconciliation_prepared");
  assert.equal(prepared.rowsWritten, 0); assert.equal(f.row(), undefined);
  assert.equal((await f.call({ ...p, dryRun: false })).status, 200);
  const state = JSON.parse(f.row().state_json);
  assert.equal(state.evidence.r2ClassA.basis, "estimated");
  for (const d of DIMENSIONS) {
    const cost = evidence(); for (const k of DIMENSIONS) cost[k].value = 0;
    cost[d].value = caps[d] - p.evidence[d].value;
    assert.equal(transitionSharedBudget(state, `fit-${d}`, { operation: "reserve", vector: cost }, now).result.decision,
      d === "actionsMinutes" ? "warn" : "allow");
    cost[d].value++;
    assert.equal(transitionSharedBudget(state, `over-${d}`, { operation: "reserve", vector: cost }, now).result.decision, "over_budget");
  }
  f.db.close();
});

test("bounds require explicit contract, valid proof reference, interval, freshness and units", async () => {
  const f = fixture();
  for (const mutate of [
    p => { p.evidenceContract = "flow-account-evidence-v2"; },
    p => { delete p.evidenceContract; },
    p => { delete p.evidence.r2ClassA.boundReference; },
    p => { p.evidence.r2ClassA.boundReference = `official-usage-sha256:${"e".repeat(64)}`; },
    p => { p.evidence.r2ClassA.lowerBound = 101; },
    p => { p.evidence.r2ClassA.value = null; },
    p => { p.evidence.r2ClassA.basis = "unknown"; },
    p => { p.evidence.r2ClassA.precision = "rounded"; },
    p => { p.evidence.r2ClassA.measuredAt = "2026-10-12T02:00:00.000Z"; },
    p => { p.evidence.r2ClassA.unit = "requests"; },
  ]) {
    const p = boundedPayload(); mutate(p);
    assert.notEqual((await f.call({ ...p, dryRun: false })).status, 200);
    assert.equal(f.row(), undefined);
  }
  f.db.close();
});

test("interval refinement preserves UNKNOWN occupancy and cannot regress proven usage or downgrade", async () => {
  const f = fixture(); await f.call({ ...boundedPayload(), dryRun: false });
  const state = JSON.parse(f.row().state_json);
  const nums = n => Object.fromEntries(DIMENSIONS.map(d => [d, n]));
  state.settled = nums(4);
  state.reservations.task = { cost: nums(50), consumed: nums(9), authorized: nums(11), status: "UNKNOWN", expiresAt: now.toISOString() };
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(state), BUDGET_SCOPE);
  const p = { ...boundedPayload(), dryRun: false, expectedRevision: 0, operationId: "b".repeat(64) };
  for (const d of DIMENSIONS) { p.evidence[d].value = 20; p.evidence[d].lowerBound = 0; }
  assert.equal((await f.call(p)).status, 200);
  const next = JSON.parse(f.row().state_json);
  assert.equal(next.evidence.r2ClassA.lowerBound, 10);
  assert.deepEqual(next.reservations, state.reservations); assert.deepEqual(next.settled, state.settled);
  assert.deepEqual(next.receipts["a".repeat(64)], state.receipts["a".repeat(64)]);
  const exact = { ...periodPayload(), evidenceContract: "flow-account-evidence-v3", dryRun: false, expectedRevision: 1, operationId: "c".repeat(64) };
  for (const d of DIMENSIONS) exact.evidence[d].value = 15;
  assert.equal((await f.call(exact)).status, 200);
  const regress = { ...boundedPayload(), dryRun: false, expectedRevision: 2, operationId: "d".repeat(64) };
  regress.evidence.r2ClassA.value = 14;
  assert.equal((await f.call(regress)).status, 409);
  assert.equal((await f.call({ ...periodPayload(), dryRun: false, expectedRevision: 2, operationId: "e".repeat(64) })).status, 409);
  const cost = evidence(); for (const d of DIMENSIONS) cost[d].basis = "estimated";
  assert.throws(() => transitionSharedBudget(next, "task", { operation: "settle", outcome: "SUCCEEDED", vector: cost }, now), /budget_requires_measured_vector/);
  const running = structuredClone(next); running.reservations.task.status = "RUNNING";
  assert.throws(() => transitionSharedBudget(running, "task", { operation: "debit", vector: cost }, now), /budget_requires_measured_vector/);
  assert.equal(f.row().revision, 2); f.db.close();
});

test("period-aware initialization is explicit, exact and read-only in dry-run", async () => {
  const f = fixture(); const p = periodPayload();
  const r = await (await f.call(p)).json();
  assert.equal(r.decision, "account_reconciliation_prepared");
  assert.equal(r.evidenceContract, "flow-account-evidence-v2");
  assert.equal(r.executionAllowed, false); assert.equal(r.rowsWritten, 0); assert.equal(f.row(), undefined);
  assert.equal((await f.call({ ...p, dryRun: false })).status, 200);
  const stored = JSON.parse(f.row().state_json);
  assert.deepEqual(stored.evidence, p.evidence); assert.equal(stored.evidenceContract, p.evidenceContract);
  const replay = await (await f.call({ ...p, dryRun: false })).json();
  assert.equal(replay.replayed, true); assert.equal(replay.rowsWritten, 0);
  f.db.close();
});

test("wrong periods, rounded labels, stale timestamps and storage GB-months cannot become admission evidence", async () => {
  const f = fixture();
  const cases = [
    p => { p.evidence.r2ClassA.precision = "rounded"; },
    p => { p.evidence.r2ClassA.value = "10.13k"; },
    p => { delete p.evidence.r2ClassA.period; },
    p => { p.evidence.r2ClassA.period.kind = "calendar_month"; },
    p => { p.evidence.r2Bytes.unit = "GB-months"; },
    p => { p.evidence.r2Bytes.period.kind = "billing_cycle"; },
    p => { p.evidence.d1RowsRead.period.start = "2026-10-12T00:00:00.000Z"; },
    p => { p.evidence.actionsMinutes.period.start = "2026-09-16T00:00:00.000Z"; },
    p => { p.evidence.r2ClassB.period.start = "2026-09-17T00:00:00.000Z"; },
    p => { p.evidence.workerRequests.period.start = "2026-10-13T00:00:00+08:00"; },
    p => { p.evidence.workerRequests.measuredAt = "2026-10-13T00:00:00.000Z"; },
    p => { p.evidence.r2ClassA.period.end = "2026-12-16T00:00:00.000Z"; },
    p => { p.evidenceContract = "unknown"; },
  ];
  for (const mutate of cases) {
    const p = periodPayload(); mutate(p); assert.notEqual((await f.call({ ...p, dryRun: false })).status, 200);
    assert.equal(f.row(), undefined);
  }
  f.db.close();
});

test("historical recovery UNKNOWN is retained but only its closed Actions envelope ages out", async () => {
  let clock = now;
  const f = fixture({ clock: () => clock });
  await f.call({ ...periodPayload(), dryRun: false });
  const s = JSON.parse(f.row().state_json);
  const task = "recovery/old/" + "a".repeat(64) + "/daily-market-data:2026-10-13:reconcile:v1/2026-10-12/flow-budget-task-v2";
  const nums = n => Object.fromEntries(DIMENSIONS.map(d => [d, n]));
  const r = s.reservations[task] = { cost: nums(20), consumed: nums(3), authorized: nums(7),
    status: "UNKNOWN", settled: "unknown_outcome", expiresAt: now.toISOString(),
    execution: { contract: "flow-budget-task-v2", inputSha256: "a".repeat(64), leaseOwner: "test", attemptCount: 2 } };
  function store() {
    for (const [key, decision, status] of [["b", "allow", "RESERVED"], ["c", "unknown_outcome", "UNKNOWN"]]) {
      s.receipts[key.repeat(64)] = { hash: key.repeat(64), result: { taskId: task, decision, status,
        expiresAt: r.expiresAt, costUpperBound: r.cost } };
    }
    f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(s), BUDGET_SCOPE);
  }
  store();
  const summary = async () => (await f.diagnostic()).json();
  assert.equal((await summary()).held.actionsMinutes, 20);
  clock = new Date("2026-11-01T00:01:00Z");
  const next = { ...periodPayload(clock, "2026-10-16T00:00:00.000Z", "2026-11-16T00:00:00.000Z"),
    dryRun: false, expectedRevision: 0, operationId: "e".repeat(64) };
  const vector = evidence(); vector.actionsMinutes.value = 9980;
  const reserve = state => transitionSharedBudget(state, "other", { operation: "reserve", vector }, clock).result.decision;
  assert.equal(reserve(s), "unknown_metrics");
  r.expiresAt = "2026-10-31T23:50:00.000Z"; store();
  assert.equal((await summary()).held.actionsMinutes, 20);
  r.expiresAt = now.toISOString(); store();
  const before = f.row();
  const view = await summary();
  assert.deepEqual(view.grossHeld, nums(20));
  assert.deepEqual(view.held, { ...nums(20), actionsMinutes: 0 });
  assert.equal(view.historicalActionsMinutes, 20);
  assert.equal(view.reservationStatusCounts.UNKNOWN, 1);
  assert.deepEqual(f.row(), before);
  assert.equal((await f.call(next)).status, 200);
  const refreshed = JSON.parse(f.row().state_json);
  assert.deepEqual(refreshed.reservations, s.reservations);
  assert.deepEqual(refreshed.caps, s.caps);
  assert.equal(reserve(refreshed), "warn");
  vector.actionsMinutes.value = 9991;
  assert.equal(reserve(refreshed), "over_budget");
  vector.actionsMinutes.value = 9980;
  assert.equal(transitionSharedBudget(refreshed, task, { operation: "authorize_step", vector }, clock).result.decision, "not_authorized");
  const over = structuredClone(refreshed);
  over.reservations[task].status = "OVER_BUDGET";
  assert.equal(reserve(over), "over_budget");
  assert.deepEqual((await summary()).held, view.held);
  delete refreshed.receipts["c".repeat(64)];
  assert.equal(reserve(refreshed), "over_budget");
  f.db.close();
});

test("calendar-month rollover does not reset an unchanged R2 billing cycle", async () => {
  let clock = new Date("2026-09-30T23:59:00Z"); const f = fixture({ clock: () => clock });
  const initial = periodPayload(clock); initial.dryRun = false;
  assert.equal((await f.call(initial)).status, 200);
  clock = new Date("2026-10-01T00:01:00Z");
  const p = { ...periodPayload(clock), dryRun: false, expectedRevision: 0, operationId: "b".repeat(64) };
  p.evidence.d1RowsRead.value = 1; p.evidence.d1RowsWritten.value = 1;
  p.evidence.workerRequests.value = 1; p.evidence.actionsMinutes.value = 1;
  p.evidence.r2ClassA.value = 1;
  assert.equal((await f.call(p)).status, 409); assert.equal(f.row().revision, 0);
  p.evidence.r2ClassA.value = 10;
  assert.equal((await f.call(p)).status, 200); assert.equal(f.row().revision, 1);
  f.db.close();
});

test("R2 mid-month rollover retains UNKNOWN holds, counters and receipts; overlap and downgrade reject", async () => {
  let clock = now; const f = fixture({ clock: () => clock });
  const initial = { ...periodPayload(), dryRun: false };
  assert.equal((await f.call(initial)).status, 200);
  const old = JSON.parse(f.row().state_json);
  const nums = n => Object.fromEntries(DIMENSIONS.map(d => [d, n]));
  old.settled = nums(4); old.reservations.task = { cost: nums(50), consumed: nums(9), authorized: nums(11),
    status: "UNKNOWN", expiresAt: "2026-10-13T03:00:00Z" };
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(old), BUDGET_SCOPE);
  const before = f.row();
  assert.equal((await f.call({ ...payload(), dryRun: false, expectedRevision: 0, operationId: "e".repeat(64) })).status, 409);
  const overlap = periodPayload(now, "2026-09-17T00:00:00.000Z", "2026-10-17T00:00:00.000Z");
  assert.equal((await f.call({ ...overlap, dryRun: false, expectedRevision: 0, operationId: "d".repeat(64) })).status, 409);
  assert.deepEqual(f.row(), before);
  clock = new Date("2026-10-16T00:01:00Z");
  const p = { ...periodPayload(clock, "2026-10-16T00:00:00.000Z", "2026-11-16T00:00:00.000Z"),
    dryRun: false, expectedRevision: 0, operationId: "b".repeat(64) };
  for (const d of ["d1RowsRead", "d1RowsWritten", "workerRequests", "r2ClassA", "r2ClassB", "r2Bytes"]) p.evidence[d].value = 1;
  assert.equal((await f.call(p)).status, 200);
  const next = JSON.parse(f.row().state_json);
  assert.deepEqual(next.reservations, old.reservations); assert.deepEqual(next.settled, old.settled);
  assert.deepEqual(next.receipts[initial.operationId], old.receipts[initial.operationId]);
  f.db.close();
});

test("legacy upgrade is explicit and cannot hide lower usage behind invented periods", async () => {
  const f = fixture(); await f.call({ ...payload(), dryRun: false });
  const p = { ...periodPayload(), dryRun: false, expectedRevision: 0, operationId: "b".repeat(64) };
  p.evidence.r2ClassA.value = 1;
  assert.equal((await f.call(p)).status, 409);
  p.evidence.r2ClassA.value = 10;
  assert.equal((await f.call(p)).status, 200);
  assert.equal(JSON.parse(f.row().state_json).evidenceContract, "flow-account-evidence-v2");
  f.db.close();
});

test("period-aware actual reservation uses all seven caps and fails at end-exclusive UTC boundary", async () => {
  const f = fixture(); await f.call({ ...periodPayload(), dryRun: false });
  const state = JSON.parse(f.row().state_json);
  const cost = evidence(); for (const d of DIMENSIONS) cost[d].value = 1;
  const within = transitionSharedBudget(state, "task", { operation: "reserve", vector: cost }, now);
  assert.equal(within.result.decision, "allow");
  for (const d of DIMENSIONS) {
    const over = structuredClone(cost); over[d].value = 10000;
    assert.equal(transitionSharedBudget(state, `large-${d}`, { operation: "reserve", vector: over }, now).result.decision, "over_budget");
  }
  const midnight = new Date("2026-10-14T00:00:00.000Z");
  // Still fresh by timestamp but its UTC-day period ended: must not admit.
  const fresh = periodPayload(new Date("2026-10-13T23:59:59.000Z")); state.evidence = fresh.evidence;
  assert.equal(transitionSharedBudget(state, "tomorrow", { operation: "reserve", vector: cost }, midnight).result.decision, "unknown_metrics");
  const old = within.state.reservations.task; old.status = "UNKNOWN";
  state.reservations.task = old;
  assert.equal(transitionSharedBudget(state, "other", { operation: "reserve", vector: cost }, midnight).result.decision, "unknown_metrics");
  assert.equal(state.reservations.task.status, "UNKNOWN"); f.db.close();
});

test("period-aware concurrent CAS refresh has one winner, and backwards observation cannot overwrite", async () => {
  const f = fixture(); await f.call({ ...periodPayload(), dryRun: false });
  const p = { ...periodPayload(), dryRun: false, expectedRevision: 0 };
  const replies = await Promise.all(Array.from({ length: 20 }, (_, i) => f.call({ ...p, operationId: (500+i).toString(16).padStart(64, "0") })));
  assert.equal(replies.filter(r => r.status === 200).length, 1); assert.equal(f.row().revision, 1);
  const older = periodPayload(new Date(now.getTime() - 1000));
  assert.equal((await f.call({ ...older, dryRun: false, expectedRevision: 1, operationId: "e".repeat(64) })).status, 409);
  assert.equal(f.row().revision, 1); f.db.close();
});

test("R2 monthly cycles accept both 28-day February and 31-day boundaries", async () => {
  for (const [at, start, end] of [
    ["2027-02-20T02:00:00Z", "2027-02-16T00:00:00.000Z", "2027-03-16T00:00:00.000Z"],
    ["2027-02-10T02:00:00Z", "2027-01-16T00:00:00.000Z", "2027-02-16T00:00:00.000Z"],
  ]) {
    const clock = new Date(at); const f = fixture({ clock: () => clock });
    const response = await (await f.call(periodPayload(clock, start, end))).json();
    assert.equal(response.decision, "account_reconciliation_prepared");
    assert.equal(response.rowsWritten, 0); assert.equal(f.row(), undefined); f.db.close();
  }
});

test("expired R2 interval alone rejects admission despite fresh observations and current daily/monthly evidence", async () => {
  const f = fixture(); await f.call({ ...periodPayload(), dryRun: false });
  const state = JSON.parse(f.row().state_json);
  const clock = new Date("2026-10-16T00:00:00.000Z");
  state.epochDay = "2026-10-16";
  state.evidence = periodPayload(clock, "2026-10-16T00:00:00.000Z", "2026-11-16T00:00:00.000Z").evidence;
  const priorCycle = periodPayload(new Date("2026-10-15T23:59:59.000Z")).evidence;
  for (const d of ["r2ClassA", "r2ClassB"]) state.evidence[d] = priorCycle[d];
  const cost = evidence(); for (const d of DIMENSIONS) cost[d].value = 1;
  const result = transitionSharedBudget(state, "next-cycle", { operation: "reserve", vector: cost }, clock);
  assert.equal(result.result.decision, "unknown_metrics");
  assert.deepEqual(result.state.reservations, {}); f.db.close();
});
test("concurrent initialization has one winner; exact replay is read-only", async () => {
  const f = fixture();
  const results = await Promise.all(Array.from({ length: 20 }, (_, i) => f.call({ ...payload(), dryRun: false,
    operationId: i.toString(16).padStart(64, "0") })));
  assert.equal(results.filter(r => r.status === 200).length, 1);
  const winner = results.findIndex(r => r.status === 200);
  const winnerId = winner.toString(16).padStart(64, "0");
  const result = await results[winner].json(); assert.equal(result.executionAllowed, false);
  const row = f.row(); assert.equal(row.revision, 0);
  const replay = await (await f.call({ ...payload(), dryRun: false, operationId: winnerId })).json();
  assert.equal(replay.replayed, true); assert.equal(replay.rowsWritten, 0);
  assert.equal(replay.executionAllowed, false);
  assert.deepEqual(f.row(), row);
  assert.equal((await f.call({ ...payload(), dryRun: false, operationId: winnerId, evidenceReference: `official-usage-sha256:${"e".repeat(64)}` })).status, 409);
  assert.match(f.sqls.find(s => s.startsWith("INSERT")), /ON CONFLICT\(scope\) DO NOTHING/);
  f.db.close();
});

test("existing account dry-run preserves row, prior lower caps and newly lowered policy", async () => {
  const f = fixture(); await f.call({ ...payload(), dryRun: false });
  const old = JSON.parse(f.row().state_json); old.caps.r2ClassA = 100;
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(old), BUDGET_SCOPE);
  const before = f.row();
  const p = { ...payload(), expectedRevision: 0, operationId: "b".repeat(64) };
  assert.equal((await (await f.call(p)).json()).decision, "account_reconciliation_prepared");
  assert.deepEqual(f.row(), before);
  assert.equal((await f.call({ ...p, dryRun: false }, "test-key", { ...caps, r2ClassB: 200 })).status, 200);
  const next = JSON.parse(f.row().state_json);
  assert.equal(next.caps.r2ClassA, 100); assert.equal(next.caps.r2ClassB, 200);
  f.db.close();
});

test("reviewed Actions policy adoption is explicit, month-scoped, CAS-protected and retains UNKNOWN", async () => {
  const at = new Date("2026-10-22T02:00:00Z");
  const f = fixture({ clock: () => at });
  await f.call({ ...periodPayload(at, "2026-10-16T00:00:00.000Z", "2026-11-16T00:00:00.000Z"), dryRun: false }, "test-key", { ...caps, actionsMinutes: 1500 });
  const old = JSON.parse(f.row().state_json);
  const nums = n => Object.fromEntries(DIMENSIONS.map(d => [d, n]));
  old.reservations.uncertain = { cost: nums(20), consumed: nums(2), authorized: nums(3), status: "UNKNOWN", expiresAt: now.toISOString() };
  old.settled = nums(4);
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(old), BUDGET_SCOPE);
  const p = { ...periodPayload(at, "2026-10-16T00:00:00.000Z", "2026-11-16T00:00:00.000Z"), expectedRevision: 0, operationId: "b".repeat(64), policyUpdate: "actions-1850-20261022" };
  const before = f.row();
  assert.equal((await f.call(p, "wrong", null)).status, 401);
  assert.equal((await f.call({ ...p, policyUpdate: "arbitrary" }, "test-key", null)).status, 409);
  assert.equal((await f.call({ ...p, expectedRevision: 9 }, "test-key", null)).status, 409);
  assert.equal((await f.call(p, "test-key", null)).status, 200);
  assert.deepEqual(f.row(), before);
  const applied = await (await f.call({ ...p, dryRun: false }, "test-key", null)).json();
  assert.equal(applied.actionsCap, 1850);
  const next = JSON.parse(f.row().state_json);
  assert.deepEqual(next.reservations, old.reservations);
  assert.deepEqual(next.settled, old.settled);
  for (const d of DIMENSIONS.filter(d => d !== "actionsMinutes")) assert.equal(next.caps[d], old.caps[d]);
  const after = f.row();
  assert.equal((await (await f.call({ ...p, dryRun: false }, "test-key", null)).json()).replayed, true);
  assert.deepEqual(f.row(), after);
  assert.equal((await f.call({ ...p, dryRun: false, expectedRevision: 1, operationId: "c".repeat(64) }, "test-key", null)).status, 409);
  f.db.close();
});

test("policy adoption expires and ordinary reconciliation never raises the stored cap", async () => {
  const f = fixture();
  await f.call({ ...periodPayload(), dryRun: false }, "test-key", { ...caps, actionsMinutes: 1500 });
  const p = { ...periodPayload(), expectedRevision: 0, operationId: "b".repeat(64), dryRun: false };
  assert.equal((await f.call(p, "test-key", null)).status, 200);
  assert.equal(JSON.parse(f.row().state_json).caps.actionsMinutes, 1500);
  f.db.close();
  const later = new Date("2026-11-01T02:00:00Z");
  const expired = fixture({ clock: () => later });
  const q = periodPayload(later, "2026-10-16T00:00:00.000Z", "2026-11-16T00:00:00.000Z");
  await expired.call({ ...q, dryRun: false }, "test-key", { ...caps, actionsMinutes: 1500 });
  const before = expired.row();
  assert.equal((await expired.call({ ...q, dryRun: false, expectedRevision: 0, operationId: "b".repeat(64), policyUpdate: "actions-1850-20261022" }, "test-key", null)).status, 409);
  assert.deepEqual(expired.row(), before); expired.db.close();
});

test("platform policy adoption retains UNKNOWN and permits needed work above internal thresholds only below platform cap", async () => {
  const f = fixture();
  const p = periodPayload(); p.evidence.actionsMinutes.value = 1860;
  await f.call({ ...p, dryRun: false }, "test-key", { ...caps, actionsMinutes: 1850 });
  const old = JSON.parse(f.row().state_json);
  delete old.actionsAdmissionPolicy;
  const nums = n => Object.fromEntries(DIMENSIONS.map(d => [d, d === "actionsMinutes" ? n : 0]));
  old.reservations.uncertain = { cost: nums(20), consumed: nums(2), authorized: nums(3), status: "UNKNOWN", expiresAt: now.toISOString() };
  old.settled = nums(5);
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(old), BUDGET_SCOPE);
  const q = { ...p, expectedRevision: 0, operationId: "b".repeat(64), policyUpdate: "platform-limit-v2" };
  const before = f.row();
  assert.equal((await f.call(q, "wrong", null)).status, 401);
  assert.equal((await f.call({ ...q, expectedRevision: 9 }, "test-key", null)).status, 409);
  assert.equal((await f.call(q, "test-key", null)).status, 200);
  assert.deepEqual(f.row(), before);
  assert.equal((await f.call({ ...q, dryRun: false }, "test-key", null)).status, 200);
  const next = JSON.parse(f.row().state_json);
  assert.equal(next.caps.actionsMinutes, 2000);
  assert.equal(next.actionsAdmissionPolicy, "platform-limit-v2");
  assert.deepEqual(next.reservations, old.reservations); assert.deepEqual(next.settled, old.settled);
  for (const d of DIMENSIONS.filter(d => d !== "actionsMinutes")) assert.equal(next.caps[d], old.caps[d]);
  const vector = n => Object.fromEntries(DIMENSIONS.map((d, i) => [d, { value: d === "actionsMinutes" ? n : 0, unit: units[i], basis: "estimated" }]));
  const allowed = transitionSharedBudget(next, "needed", { operation: "reserve", vector: vector(20) }, now);
  assert.equal(allowed.result.decision, "warn");
  const repeated = transitionSharedBudget(allowed.state, "needed", { operation: "reserve", vector: vector(20) }, now);
  assert.equal(repeated.result.decision, "idempotent");
  assert.deepEqual(repeated.state.reservations, allowed.state.reservations);
  assert.equal(transitionSharedBudget(next, "boundary", { operation: "reserve", vector: vector(115) }, now).result.decision, "warn");
  assert.equal(transitionSharedBudget(next, "overflow", { operation: "reserve", vector: vector(116) }, now).result.decision, "over_budget");
  const step = transitionSharedBudget(allowed.state, "needed", { operation: "authorize_step", vector: vector(21) }, now);
  assert.equal(step.result.decision, "step_over_budget");
  const missing = structuredClone(next); missing.evidence.actionsMinutes = { ...missing.evidence.actionsMinutes, value: null, basis: "unknown" };
  assert.equal(transitionSharedBudget(missing, "unknown", { operation: "reserve", vector: vector(1) }, now).result.decision, "unknown_metrics");
  const row = f.row();
  assert.equal((await (await f.call({ ...q, dryRun: false }, "test-key", null)).json()).replayed, true);
  assert.deepEqual(f.row(), row); f.db.close();
});

test("platform adoption has one CAS winner and cannot reinterpret a custom lower ceiling", async () => {
  for (const prior of [1500, 1850, 1575]) {
    const f = fixture();
    const p = periodPayload();
    await f.call({ ...p, dryRun: false }, "test-key", { ...caps, actionsMinutes: prior });
    const update = { ...p, dryRun: false, expectedRevision: 0, policyUpdate: "platform-limit-v2" };
    const replies = await Promise.all(["b", "c"].map(id => f.call({ ...update, operationId: id.repeat(64) }, "test-key", null)));
    assert.deepEqual(replies.map(r => r.status).sort(), prior === 1575 ? [409, 409] : [200, 409]);
    assert.equal(JSON.parse(f.row().state_json).caps.actionsMinutes, prior === 1575 ? 1575 : 2000);
    f.db.close();
  }
});

test("true month rollover preserves holds and charges; storage may decrease", async () => {
  const f = fixture(); await f.call({ ...payload(), dryRun: false });
  const old = JSON.parse(f.row().state_json);
  old.epochDay = "2026-09-30"; old.epochMonth = "2026-09";
  const nums = n => Object.fromEntries(DIMENSIONS.map(d => [d, n]));
  old.settled = nums(4); old.reservations.task = { cost: nums(50), consumed: nums(9), authorized: nums(11),
    status: "UNKNOWN", expiresAt: "2026-09-30T03:00:00Z" };
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(old), BUDGET_SCOPE);
  const metrics = evidence(); for (const d of DIMENSIONS) metrics[d].value = 1;
  assert.equal((await f.call({ ...payload(), dryRun: false, expectedRevision: 0, operationId: "b".repeat(64), evidence: metrics })).status, 200);
  const next = JSON.parse(f.row().state_json);
  assert.equal(next.epochMonth, "2026-10");
  assert.deepEqual(next.reservations, old.reservations); assert.deepEqual(next.settled, old.settled);
  assert.deepEqual(next.receipts[payload().operationId], old.receipts[payload().operationId]);
  const smallerStorage = structuredClone(metrics); smallerStorage.r2Bytes.value = 0;
  assert.equal((await f.call({ ...payload(), dryRun: false, expectedRevision: 1, operationId: "c".repeat(64), evidence: smallerStorage })).status, 200);
  const dailyRegression = structuredClone(smallerStorage); dailyRegression.d1RowsRead.value = 0;
  assert.equal((await f.call({ ...payload(), dryRun: false, expectedRevision: 2, operationId: "e".repeat(64), evidence: dailyRegression })).status, 409);
  assert.equal(f.row().revision, 2); f.db.close();
});

test("unknown provider metadata stays null; storage errors never create account", async () => {
  const f = fixture({ unknownMeta: true });
  const reply = await (await f.call({ ...payload(), dryRun: false })).json();
  assert.equal(reply.rowsRead, null); assert.equal(reply.rowsWritten, null);
  assert.equal(reply.executionAllowed, false); f.db.close();
  const broken = fixture({ fail: true });
  const error = await broken.call({ ...payload(), dryRun: false });
  assert.equal(error.status, 503); assert.equal((await error.json()).error, "budget_storage_unavailable");
  assert.equal(broken.row(), undefined); broken.db.close();
});

test("receipt capacity rejects without overwriting existing account", async () => {
  const f = fixture(); await f.call({ ...payload(), dryRun: false });
  const state = JSON.parse(f.row().state_json);
  for (let i = 0; i < 127; i++) state.receipts[`fixture-${i}`] = { hash: "f".repeat(64), result: { decision: "held" } };
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(state), BUDGET_SCOPE);
  const before = f.row();
  const response = await f.call({ ...payload(), dryRun: false, expectedRevision: 0, operationId: "b".repeat(64) });
  assert.equal(response.status, 409); assert.equal((await response.json()).error, "budget_receipt_capacity");
  assert.deepEqual(f.row(), before); f.db.close();
});
test("refresh and rollover preserve UNKNOWN holds, receipts and all counters", async () => {
  const f = fixture(); await f.call({ ...payload(), dryRun: false });
  const old = JSON.parse(f.row().state_json);
  old.epochDay = "2026-10-12";
  const nums = n => Object.fromEntries(DIMENSIONS.map(d => [d, n]));
  old.settled = nums(4);
  old.reservations.task = { cost: nums(50), consumed: nums(9), authorized: nums(11),
    status: "UNKNOWN", expiresAt: "2026-10-12T03:00:00Z" };
  f.db.prepare("UPDATE pipeline_budget_account SET state_json=? WHERE scope=?").run(JSON.stringify(old), BUDGET_SCOPE);
  const p = { ...payload(), operationId: "b".repeat(64), expectedRevision: 0, dryRun: false };
  const results = await Promise.all(Array.from({ length: 20 }, (_, i) => f.call({ ...p, operationId: (100+i).toString(16).padStart(64, "0") })));
  assert.equal(results.filter(r => r.status === 200).length, 1);
  const next = JSON.parse(f.row().state_json);
  assert.equal(next.epochDay, "2026-10-13"); assert.equal(f.row().revision, 1);
  assert.deepEqual(next.reservations, old.reservations); assert.deepEqual(next.settled, old.settled);
  assert.deepEqual(next.receipts[payload().operationId], old.receipts[payload().operationId]);
  const backward = { ...p, expectedRevision: 1, operationId: "c".repeat(64), evidence: evidence() };
  backward.evidence.r2ClassA.value = 1;
  assert.equal((await f.call(backward)).status, 409);
  assert.equal(f.row().revision, 1);
  const plan = f.db.prepare("EXPLAIN QUERY PLAN SELECT revision,state_json FROM pipeline_budget_account WHERE scope=? LIMIT 1").all(BUDGET_SCOPE);
  assert.match(JSON.stringify(plan), /SEARCH.*INDEX/);
  f.db.close();
});
