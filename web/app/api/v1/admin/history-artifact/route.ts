import { runtimeEnv } from "@/app/lib/dashboard-store";
import { encodeRawWire, RAW_WIRE_CONTRACT } from "@/app/lib/raw-wire";
import {
  HistoryArtifactCandidateLimitError,
  listUnindexedHistoryArtifactCandidates,
} from "@/app/lib/history-artifact-list";
import { sha256Hex } from "@/app/lib/source-observation";

export const dynamic = "force-dynamic";

const ISO_DATE = /^\d{4}-\d{2}-\d{2}$/;
const ETF_SOURCE = /^(sse|szse)$/;
const DATASET = /^(etf_scale|etf_pcf)$/;
const FILE_NAME = /^[a-z0-9-]{1,24}$/;
const MAX_OBJECT_BYTES = 12_000_000;

function secureEqual(left: string, right: string): boolean {
  if (left.length !== right.length) return false;
  let difference = 0;
  for (let index = 0; index < left.length; index += 1) {
    difference |= left.charCodeAt(index) ^ right.charCodeAt(index);
  }
  return difference === 0;
}

function badRequest(error: string, status = 400): Response {
  return Response.json({ error }, { status });
}

async function pinnedOfficialObject(query: URLSearchParams, bucket: R2Bucket): Promise<Response> {
  const key = query.get("archive_key") ?? "";
  const expected = query.get("archive_sha256") ?? "";
  const metadataRaw = query.get("archive_metadata_raw_sha256");
  const normalizedRaw = query.get("archive_normalized_raw_sha256");
  const discoveryRaw = metadataRaw ?? normalizedRaw;
  const digest = discoveryRaw ?? expected;
  const match = /^market-data\/(raw|normalized)\/(sse|szse|bse|hkex)\/([a-z_]+)\/(\d{4}-\d{2}-\d{2}(?:_\d{4}-\d{2}-\d{2})?)\/([a-f0-9]{64})(.*)$/.exec(key);
  const pairs: Record<string, string[]> = {
    sse: ["etf_scale", "etf_nav", "etf_pcf", "margin_market_daily", "margin_security_daily"],
    szse: ["etf_scale", "margin_market_daily"], bse: ["margin_market_daily"], hkex: ["stock_connect_daily"],
  };
  const discoveryField = metadataRaw !== null ? "archive_metadata_raw_sha256" : "archive_normalized_raw_sha256";
  const allowed = discoveryRaw === null ? ["archive_key", "archive_sha256"] : ["archive_key", discoveryField];
  const wireContract = query.get("raw_wire");
  if (wireContract !== null) allowed.push("raw_wire");
  if (!match || match[0] !== key || key.length > 500 || !/^[a-f0-9]{64}$/.test(digest)
      || !pairs[match[2]]?.includes(match[3]) || [...query.keys()].some(k => !allowed.includes(k))) {
    return badRequest("invalid_pinned_official_object");
  }
  const [, kind, source, dataset, partition, rawSha, suffix] = match;
  if (wireContract !== null && (wireContract !== RAW_WIRE_CONTRACT || discoveryRaw !== null
      || kind !== "raw" || source !== "szse" || dataset !== "etf_scale" || suffix !== ".json")) {
    return badRequest("invalid_raw_wire_scope");
  }
  if (metadataRaw !== null && (kind !== "raw" || suffix !== ".metadata.json" || metadataRaw !== rawSha)) {
    return badRequest("invalid_pinned_official_metadata");
  }
  if (normalizedRaw !== null && (kind !== "normalized" || dataset === "etf_scale" || normalizedRaw !== rawSha)) {
    return badRequest("invalid_pinned_official_normalized");
  }
  if ((partition.includes("_") && (source !== "sse" || dataset !== "margin_market_daily"))
      || (kind === "raw" ? !/^\.(json|js|jsonp|xlsx|gz|metadata\.json)$/.test(suffix)
        : dataset === "stock_connect_daily" ? !/^\/(summary|top)\.csv$/.test(suffix)
          : suffix !== `/data.csv${dataset === "etf_pcf" ? ".gz" : ""}`)) {
    return badRequest("invalid_pinned_official_object");
  }
  // One exact key, no D1/latest-pointer lookup and no bucket list. Legacy
  // normalized keys are mutable projections; discovery binds their actual
  // bytes before approval, while execution still uses exact hash reads.
  const object = await bucket.get(key);
  if (!object?.body) return badRequest("artifact_not_found", 404);
  const sourceLimit = wireContract === null ? 2_000_000 : 4_000_000;
  if (object.size > sourceLimit) return badRequest("artifact_too_large", 413);
  const bytes = new Uint8Array(await new Response(object.body).arrayBuffer());
  if (bytes.byteLength > sourceLimit) return badRequest("artifact_too_large", 413);
  const actual = await sha256Hex(bytes);
  if (metadataRaw !== null) {
    // Metadata is first-observation evidence: recollecting unchanged raw bytes
    // must not substitute a later observation's JSON for this immutable object.
    let metadata: Record<string, unknown>;
    try { metadata = JSON.parse(new TextDecoder().decode(bytes)); }
    catch { return badRequest("archive_metadata_identity_mismatch", 409); }
    const identity = metadata?.source as Record<string, unknown> | undefined;
    const rawKey = metadata?.archived_raw_key;
    if (metadata?.sha256 !== rawSha || metadata?.requested_date !== partition
        || identity?.source_id !== source || identity?.dataset !== dataset
        || metadata?.release_id !== `${dataset}:${source}:${partition}:${rawSha.slice(0, 16)}`
        || typeof rawKey !== "string" || !new RegExp(`^market-data/raw/${source}/${dataset}/${partition}/${rawSha}\\.(json|js|jsonp|xlsx|gz)$`).test(rawKey)) {
      return badRequest("archive_metadata_identity_mismatch", 409);
    }
  } else if (normalizedRaw === null && actual !== expected) return badRequest("archive_object_hash_mismatch", 409);
  if (wireContract !== null) {
    const envelope = await encodeRawWire(bytes);
    return Response.json(envelope, {headers: {"Cache-Control": "private, no-store",
      "X-Flow-Archive-Key": key, "X-Flow-Archive-Sha256": actual,
      "X-Flow-Raw-Wire-Contract": RAW_WIRE_CONTRACT}});
  }
  return new Response(bytes, { headers: { "Cache-Control": "private, no-store",
    "Content-Type": key.endsWith(".csv.gz") ? "application/gzip" : "application/octet-stream",
    "X-Flow-Archive-Key": key, "X-Flow-Archive-Sha256": actual,
    ...(discoveryRaw !== null ? { "X-Flow-Archive-Raw-Sha256": rawSha } : {}) } });
}

function expectedPair(source: string, dataset: string): boolean {
  return dataset === "etf_scale" ? source === "sse" || source === "szse" : source === "sse";
}

async function pointerFor(runtime: Awaited<ReturnType<typeof runtimeEnv>>, source: string, dataset: string, tradeDate: string, file: string, indexed = false, meter?: { rowsRead: number | null }) {
  if (!runtime.DB || (!indexed && (source !== "sse" || dataset !== "etf_pcf"))) return null;
  try {
    const query = runtime.DB.prepare(
      `SELECT revision_id AS revisionId, object_key AS objectKey, sha256, content_encoding AS contentEncoding,
              row_count AS rowCount, observed_at AS observedAt, status
         FROM history_artifact_pointer
        WHERE source_id = ? AND dataset = ? AND trade_date = ? AND file_name = ? AND status = 'READY'
        LIMIT 1`,
    ).bind(source, dataset, tradeDate, file);
    if (meter) {
      meter.rowsRead = null;
      const result = await query.all<Record<string, unknown>>();
      const count = result.meta?.rows_read;
      if (typeof count === "number" && Number.isSafeInteger(count) && count >= 0) meter.rowsRead = count;
      return result.results?.[0] ?? null;
    }
    return await query.first<Record<string, unknown>>();
  } catch (error) {
    if (indexed) throw error; // A failed lookup is not a proven missing archive.
    // The additive pointer table may not exist on an older Worker schema.
    // Falling back preserves the legacy route until the migration is deployed.
    return null;
  }
}

function metadataError(error: string, status: number): Response {
  return new Response(null, { status, headers: { "Cache-Control": "private, no-store", "X-Flow-Error": error } });
}

/** Metadata-only counterpart to GET, used by bounded inventory tools. */
export async function HEAD(request: Request): Promise<Response> {
  const runtime = await runtimeEnv();
  const suppliedKey = request.headers.get("authorization")?.replace(/^Bearer\s+/i, "") ?? "";
  if (!runtime.INGEST_API_KEY || !suppliedKey || !secureEqual(suppliedKey, runtime.INGEST_API_KEY)) {
    return metadataError("unauthorized", 401);
  }
  if (!runtime.RAW_BUCKET) return metadataError("raw_bucket_unavailable", 503);

  const query = new URL(request.url).searchParams;
  const tradeDate = query.get("date") ?? "";
  const source = query.get("source") ?? "";
  const dataset = query.get("dataset") ?? "";
  const file = query.get("file") ?? "data";
  const parsedDate = new Date(`${tradeDate}T00:00:00.000Z`);
  if (!ISO_DATE.test(tradeDate) || Number.isNaN(parsedDate.valueOf())
      || parsedDate.toISOString().slice(0, 10) !== tradeDate) return metadataError("invalid_date", 400);
  if (!ETF_SOURCE.test(source) || !DATASET.test(dataset) || !FILE_NAME.test(file)) {
    return metadataError("invalid_artifact_identity", 400);
  }
  if (!expectedPair(source, dataset)) return metadataError("unsupported_artifact_pair", 400);
  const selection = query.get("selection");
  if (selection !== null && (selection !== "indexed-or-single" || file !== "data")) {
    return metadataError("invalid_artifact_selection", 400);
  }
  if ([...query.keys()].some((key) => !["date", "source", "dataset", "file", "selection", "indexed"].includes(key))) {
    return metadataError("invalid_artifact_identity", 400);
  }
  if (query.get("indexed") !== null && (query.get("indexed") !== "1" || dataset !== "etf_scale" || file !== "data")) {
    return metadataError("invalid_artifact_selection", 400);
  }

  const indexed = query.get("indexed") === "1" || selection === "indexed-or-single";
  const dateCandidates = [tradeDate, tradeDate.replaceAll("-", "")];
  const expectedPrefix = `market-data/normalized/${source}/${dataset}/`;
  const allowedKey = (key: string): boolean => dateCandidates.some((candidate) =>
    key.startsWith(`${expectedPrefix}${candidate}/`)
      && (key.endsWith(`/${file}.csv`) || key.endsWith(`/${file}.csv.gz`)));
  try {
    const pointer = await pointerFor(runtime, source, dataset, tradeDate, file, indexed);
    if (query.get("indexed") === "1" && !pointer) return metadataError("artifact_not_found", 404);
    if (pointer?.objectKey && typeof pointer.objectKey === "string") {
      if (!allowedKey(pointer.objectKey)) return metadataError("artifact_identity_mismatch", 409);
      const object = await runtime.RAW_BUCKET.head(pointer.objectKey);
      if (!object) return metadataError("artifact_not_found", 404);
      if (typeof object.size !== "number" || object.size > MAX_OBJECT_BYTES
          || (dataset === "etf_scale" && file === "data" && object.size > 2_000_000)) {
        return metadataError("artifact_too_large", 413);
      }
      const objectDigest = object.customMetadata?.sha256;
      if (objectDigest && pointer.sha256 && objectDigest !== pointer.sha256) {
        return metadataError("artifact_metadata_mismatch", 409);
      }
      const digest = objectDigest ?? pointer.sha256;
      if (typeof digest !== "string" || !/^[a-f0-9]{64}$/.test(digest)) {
        return metadataError("artifact_metadata_invalid", 409);
      }
      return new Response(null, { headers: {
        "Cache-Control": "private, no-store", "Content-Length": String(object.size),
        "X-Flow-Normalized-Key": pointer.objectKey, "X-Flow-Normalized-Sha256": digest,
        "X-Flow-Trade-Date": tradeDate, "X-Flow-Pcf-Revision": String(pointer.revisionId ?? ""),
      } });
    }

    let candidates: Awaited<ReturnType<typeof listUnindexedHistoryArtifactCandidates>>;
    try {
      candidates = await listUnindexedHistoryArtifactCandidates(
        runtime.RAW_BUCKET,
        dateCandidates.map((candidate) => `${expectedPrefix}${candidate}/`),
        file,
      );
    } catch (error) {
      if (error instanceof HistoryArtifactCandidateLimitError) return metadataError(error.code, 413);
      throw error;
    }
    if (!candidates.length) return metadataError("artifact_not_found", 404);
    if (selection === "indexed-or-single" && candidates.length !== 1) {
      return metadataError("artifact_selection_ambiguous", 409);
    }
    candidates.sort((left, right) => right.uploaded.getTime() - left.uploaded.getTime() || left.key.localeCompare(right.key));
    const selected = candidates[0];
    if (!allowedKey(selected.key)) return metadataError("artifact_identity_mismatch", 409);
    const object = await runtime.RAW_BUCKET.head(selected.key);
    if (!object) return metadataError("artifact_not_found", 404);
    if (typeof object.size !== "number" || object.size > MAX_OBJECT_BYTES
        || (dataset === "etf_scale" && file === "data" && object.size > 2_000_000)) {
      return metadataError("artifact_too_large", 413);
    }
    return new Response(null, { headers: {
      "Cache-Control": "private, no-store", "Content-Length": String(object.size),
      "X-Flow-Normalized-Key": selected.key,
      "X-Flow-Normalized-Sha256": object.customMetadata?.sha256 ?? "",
      "X-Flow-Normalized-Candidate-Count": String(candidates.length),
      "X-Flow-Normalized-Selection": candidates.length > 1 ? "latest-uploaded" : "single",
      "X-Flow-Trade-Date": tradeDate,
    } });
  } catch {
    console.warn("history artifact metadata export unavailable");
    return metadataError("history_artifact_metadata_unavailable", 503);
  }
}

export async function GET(request: Request): Promise<Response> {
  const runtime = await runtimeEnv();
  const suppliedKey = request.headers.get("authorization")?.replace(/^Bearer\s+/i, "") ?? "";
  if (!runtime.INGEST_API_KEY || !suppliedKey || !secureEqual(suppliedKey, runtime.INGEST_API_KEY)) {
    return badRequest("unauthorized", 401);
  }
  if (!runtime.RAW_BUCKET) return badRequest("raw_bucket_unavailable", 503);

  const query = new URL(request.url).searchParams;
  if (query.has("archive_key") || query.has("archive_sha256") || query.has("archive_metadata_raw_sha256")
      || query.has("archive_normalized_raw_sha256")) {
    try { return await pinnedOfficialObject(query, runtime.RAW_BUCKET); }
    catch { return badRequest("archive_object_unavailable", 503); }
  }
  const tradeDate = query.get("date") ?? "";
  const source = query.get("source") ?? "";
  const dataset = query.get("dataset") ?? "";
  const file = query.get("file") ?? "data";
  if (!ISO_DATE.test(tradeDate)) return badRequest("invalid_date");
  if (!ETF_SOURCE.test(source) || !DATASET.test(dataset) || !FILE_NAME.test(file)) {
    return badRequest("invalid_artifact_identity");
  }
  if (!expectedPair(source, dataset)) return badRequest("unsupported_artifact_pair");
  const selection = query.get("selection");
  if (selection !== null && (selection !== "indexed-or-single" || dataset !== "etf_scale" || file !== "data")) {
    return badRequest("invalid_artifact_selection");
  }
  const preferIndexed = selection === "indexed-or-single";
  const meter = query.get("metrics") === "1" ? { rowsRead: 0 as number | null } : undefined;
  const metricHeaders = (lists: number): Record<string, string> => meter ? {
    "X-Flow-D1-Rows-Read": meter.rowsRead === null ? "unknown" : String(meter.rowsRead),
    "X-Flow-D1-Rows-Written": "0", "X-Flow-R2-Class-A": String(lists),
    "X-Flow-R2-Class-B": "1", "X-Flow-R2-Write-Bytes": "0",
  } : {};
  const revision = query.get("revision");
  if (revision !== null && (query.get("indexed") !== "1" || dataset !== "etf_scale"
      || file !== "data" || !/^[a-f0-9]{64}$/.test(revision))) return badRequest("invalid_archive_revision");

  const dateCandidates = [tradeDate, tradeDate.replaceAll("-", "")];
  try {
    // A pinned candidate must not follow the mutable latest-pointer row.
    // The caller can read only this exact source/date/data.csv namespace;
    // it still verifies response key, stored hash and actual body bytes.
    if (revision !== null) {
      const key = `market-data/normalized/${source}/etf_scale/${tradeDate}/${revision}/data.csv`;
      const object = await runtime.RAW_BUCKET.get(key);
      if (!object?.body) return badRequest("artifact_not_found", 404);
      if (object.size > 2_000_000) return badRequest("artifact_too_large", 413);
      const metadata = object.customMetadata ?? {};
      if (!/^[a-f0-9]{64}$/.test(metadata.sha256 ?? "") || metadata.sourceId !== source
          || metadata.dataset !== dataset || (metadata.normalizedKeyVersion !== undefined
            && (metadata.normalizedKeyVersion !== "normalized-source-wire-sha256-v1"
              || !/^[a-f0-9]{64}$/.test(metadata.rawSha256 ?? "")
              || metadata.wireSha256 !== metadata.sha256
              || await sha256Hex(new TextEncoder().encode(`${metadata.rawSha256}:${metadata.wireSha256}`)) !== revision))) {
        return badRequest("archive_revision_metadata_mismatch", 409);
      }
      return new Response(object.body, { headers: {
        "Cache-Control": "private, no-store", "Content-Type": "text/csv; charset=utf-8",
        "X-Flow-Normalized-Key": key, "X-Flow-Normalized-Sha256": metadata.sha256,
        "X-Flow-Trade-Date": tradeDate, "X-Flow-Pcf-Revision": revision,
        // Exact revision reads bypass D1 and listing, but still consume one
        // R2 GET. Keep opt-in metering complete for retained preparation.
        ...metricHeaders(0),
      } });
    }
    const pointer = await pointerFor(runtime, source, dataset, tradeDate, file, query.get("indexed") === "1" || preferIndexed, meter);
    if (query.get("indexed") === "1" && !pointer) return badRequest("artifact_not_found", 404);
    if (pointer?.objectKey && typeof pointer.objectKey === "string") {
      const object = await runtime.RAW_BUCKET.get(pointer.objectKey);
      if (!object?.body) return badRequest("artifact_not_found", 404);
      if ((query.get("indexed") === "1" || preferIndexed) && object.size > 2_000_000) return badRequest("artifact_too_large", 413);
      const isGzip = pointer.objectKey.endsWith(".gz");
      return new Response(object.body, {
        headers: {
          "Cache-Control": "private, no-store",
          "Content-Type": isGzip ? "application/gzip" : "text/csv; charset=utf-8",
          "Content-Disposition": `attachment; filename="${source}-${dataset}-${tradeDate}-${file}${isGzip ? ".csv.gz" : ".csv"}"`,
          "X-Flow-Normalized-Key": pointer.objectKey,
          "X-Flow-Normalized-Sha256": String(pointer.sha256 ?? ""),
          "X-Flow-Trade-Date": tradeDate,
          "X-Flow-Pcf-Revision": String(pointer.revisionId ?? ""),
          ...metricHeaders(0),
        },
      });
    }
    let candidates: Awaited<ReturnType<typeof listUnindexedHistoryArtifactCandidates>>;
    try {
      candidates = await listUnindexedHistoryArtifactCandidates(
        runtime.RAW_BUCKET,
        dateCandidates.map(
          (requestedDate) =>
            `market-data/normalized/${source}/${dataset}/${requestedDate}/`,
        ),
        file,
      );
    } catch (error) {
      if (error instanceof HistoryArtifactCandidateLimitError) {
        return badRequest(error.code, 413);
      }
      throw error;
    }
    if (!candidates.length) return badRequest("artifact_not_found", 404);
    // Rolling reconstruction may use a proven index or a unique legacy file,
    // never a latest-uploaded guess among different immutable revisions.
    if (preferIndexed && candidates.length !== 1) return badRequest("artifact_selection_ambiguous", 409);
    // A date can legitimately have more than one immutable object after a
    // corrected or retried official publication.  The normalized D1 tables
    // already resolve the same business key by latest observed_at; use the
    // same deterministic rule for historical ETF/PCF reconstruction.  The
    // selected key and candidate count are returned as lineage headers so a
    // partition never hides which immutable object was consumed.
    candidates.sort(
      (left, right) =>
        right.uploaded.getTime() - left.uploaded.getTime() ||
        left.key.localeCompare(right.key),
    );
    const selected = candidates[0];
    const key = selected.key;
    const object = await runtime.RAW_BUCKET.get(key);
    if (!object?.body) return badRequest("artifact_not_found", 404);
    // Date-based ETF candidate resolution is a diagnostic read, not a bulk
    // archive export. Enforce its two-MB ceiling in the Worker before the R2
    // stream is returned; a client-side read cap alone is not sufficient.
    if (dataset === "etf_scale" && file === "data"
        && (typeof object.size !== "number" || object.size > 2_000_000)) {
      return badRequest("artifact_too_large", 413);
    }
    if (typeof object.size === "number" && object.size > MAX_OBJECT_BYTES) {
      return badRequest("artifact_too_large", 413);
    }
    const isGzip = key.endsWith(".csv.gz");
    return new Response(object.body, {
      headers: {
        "Cache-Control": "private, no-store",
        "Content-Type": isGzip ? "application/gzip" : "text/csv; charset=utf-8",
        "Content-Disposition": `attachment; filename="${source}-${dataset}-${tradeDate}-${file}${isGzip ? ".csv.gz" : ".csv"}"`,
        "X-Flow-Normalized-Key": key,
        "X-Flow-Normalized-Sha256": object.customMetadata?.sha256 ?? "",
        "X-Flow-Normalized-Candidate-Count": String(candidates.length),
        ...metricHeaders(dateCandidates.length),
        "X-Flow-Normalized-Selection": candidates.length > 1 ? "latest-uploaded" : "single",
        "X-Flow-Trade-Date": tradeDate,
      },
    });
  } catch (error) {
    console.error("history artifact export failed", error);
    return Response.json(
      { error: "history_artifact_export_failed" },
      { status: 503, headers: { "Cache-Control": "no-store" } },
    );
  }
}
