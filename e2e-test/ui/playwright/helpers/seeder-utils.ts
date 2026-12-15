/**
 * Shared utilities for test data seeders.
 *
 * extractUrn and waitForSync were duplicated across cli-seeder, graphql-seeder,
 * and rest-seeder. This module is the single canonical source.
 */

import * as fs from 'fs';
import * as path from 'path';
import type { APIRequestContext } from '@playwright/test';

export type Urn = string;

// ── Waiting for seeded writes to settle ─────────────────────────────────────

const MCP_LAG_ENDPOINTS = ['mcp'] as const;
const MCL_LAG_ENDPOINTS = ['mcl', 'mcl-timeseries'] as const;

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Committed offset and lag of one consumer-group partition. */
export interface PartitionOffset {
  offset: number;
  lag: number;
}

/** A partition's log-end offset at checkpoint time, which its consumer has to pass. */
export interface OffsetTarget {
  endpoint: string;
  partition: string;
  target: number;
}

/**
 * Committed offset and lag of every partition the endpoint's consumer groups have committed
 * to, keyed `group/topic/partition`, or null when they cannot be read: the endpoint cannot be
 * reached (missing privilege, older GMS), or it answers without per-partition figures. GMS
 * catches offset-read failures and still returns 200, with no consumer groups, no topics or no
 * partitions, so none of those count as "nothing to wait for".
 * Same endpoints and envelope as smoke-test/utilities/consistency_utils.py.
 */
export async function readPartitionOffsets(
  api: APIRequestContext,
  gmsBaseUrl: string,
  endpoint: string,
): Promise<Map<string, PartitionOffset> | null> {
  const resp = await api
    .get(`${gmsBaseUrl}/openapi/operations/messaging/${endpoint}/consumer/lag?skipCache=true&detailed=true`, {
      failOnStatusCode: false,
      timeout: 5_000,
    })
    .catch(() => null);
  if (!resp?.ok()) return null;
  const body = (await resp.json().catch(() => null)) as {
    consumerGroups?: Record<
      string,
      Record<string, { partitions?: Record<string, { offset?: number | null; lag?: number | null } | null> | null }>
    >;
  } | null;
  const groups = Object.entries(body?.consumerGroups ?? {});
  if (groups.length === 0) return null;
  const offsets = new Map<string, PartitionOffset>();
  for (const [group, topics] of groups) {
    const topicEntries = Object.entries(topics ?? {});
    if (topicEntries.length === 0) return null;
    for (const [topic, info] of topicEntries) {
      const partitions = Object.entries(info?.partitions ?? {});
      if (partitions.length === 0) return null;
      for (const [partition, position] of partitions) {
        if (typeof position?.offset !== 'number' || typeof position.lag !== 'number') return null;
        offsets.set(`${group}/${topic}/${partition}`, { offset: position.offset, lag: position.lag });
      }
    }
  }
  return offsets;
}

/**
 * Checkpoint the consumers behind `endpoints`: the log-end offset of every partition that still
 * has lag. Writes acknowledged before this call sit at or below it; writes made afterwards by
 * other workers do not move it. Null when the offsets cannot be read.
 */
export async function captureOffsetTargets(
  api: APIRequestContext,
  gmsBaseUrl: string,
  endpoints: readonly string[],
): Promise<OffsetTarget[] | null> {
  const targets: OffsetTarget[] = [];
  for (const endpoint of endpoints) {
    const offsets = await readPartitionOffsets(api, gmsBaseUrl, endpoint);
    if (!offsets) return null;
    for (const [partition, { offset, lag }] of offsets) {
      if (lag > 0) targets.push({ endpoint, partition, target: offset + lag });
    }
  }
  return targets;
}

/**
 * Poll until every partition's committed offset has passed its target. Stops at `deadline`, or
 * once no outstanding partition has advanced for `stallMs`: a backlog that is draining is waited
 * out, a consumer that has stopped is not. Returns the targets still outstanding.
 */
export async function awaitOffsetTargets(
  api: APIRequestContext,
  gmsBaseUrl: string,
  targets: OffsetTarget[],
  { deadline, stallMs, pollMs }: { deadline: number; stallMs: number; pollMs: number },
): Promise<OffsetTarget[]> {
  let remaining = targets;
  const lastSeen = new Map<OffsetTarget, number>();
  let lastProgress = Date.now();
  for (let first = true; remaining.length > 0 && Date.now() < deadline; first = false) {
    // Check before the first sleep: the consumer has often caught up already.
    if (!first) await sleep(pollMs);
    const reads = new Map<string, Map<string, PartitionOffset> | null>();
    for (const endpoint of new Set(remaining.map((t) => t.endpoint))) {
      reads.set(endpoint, await readPartitionOffsets(api, gmsBaseUrl, endpoint));
    }
    remaining = remaining.filter((t) => {
      const committed = reads.get(t.endpoint)?.get(t.partition)?.offset;
      if (committed === undefined) return true;
      const previous = lastSeen.get(t);
      lastSeen.set(t, committed);
      if (committed >= t.target || (previous !== undefined && committed > previous)) lastProgress = Date.now();
      return committed < t.target;
    });
    if (Date.now() - lastProgress > stallMs) break;
  }
  return remaining;
}

/**
 * Wait until the writes just sent to GMS have been consumed by every hook.
 *
 * The search index writes and the other async MCL hooks (siblings, lineage features, …) run in
 * the consumers. Waiting for total consumer lag to reach zero does not work while other workers
 * keep writing, and gives up on writes still queued behind someone else's backlog (a scale suite
 * seeding a 1000-column dataset on another worker queues thousands of MCLs ahead of them). So,
 * like smoke-test's wait_for_offsets_to_be_consumed, this checkpoints each partition's end offset
 * and waits for the committed offset to pass it, for as long as the consumer keeps advancing:
 *
 *   1. MCP: an async write is only an MCP until the MCE consumer turns it into an MCL.
 *   2. MCL: the writes themselves.
 *   3. MCP, then 4. MCL, again: hooks that consumed step 2 may have written follow-up aspects.
 *      The siblings hook writes them async, so their MCLs do not exist until step 3 is done;
 *      checkpointing MCL alongside MCP would miss them.
 *
 * Consumed means the bulk writes were acknowledged, not that they are searchable: the index
 * refresh (1s) can still be pending, so `refreshMs` is waited afterwards.
 *
 * Falls back to a fixed wait when offsets cannot be read, e.g. on a deployed environment where
 * the token lacks the system-status privilege.
 */
export async function waitForSeededWritesToSettle(
  api: APIRequestContext,
  gmsBaseUrl: string,
  { timeoutMs = 120_000, stallMs = 30_000, fallbackMs = 15_000, pollMs = 500, refreshMs = 1_500 } = {},
): Promise<{ waitedMs: number; usedFallback: boolean; settled: boolean; outstanding: number }> {
  const start = Date.now();
  const deadline = start + timeoutMs;
  for (const endpoints of [MCP_LAG_ENDPOINTS, MCL_LAG_ENDPOINTS, MCP_LAG_ENDPOINTS, MCL_LAG_ENDPOINTS]) {
    const targets = await captureOffsetTargets(api, gmsBaseUrl, endpoints);
    if (targets === null) {
      await sleep(Math.max(0, fallbackMs - (Date.now() - start)));
      return { waitedMs: Date.now() - start, usedFallback: true, settled: false, outstanding: 0 };
    }
    const remaining = await awaitOffsetTargets(api, gmsBaseUrl, targets, { deadline, stallMs, pollMs });
    if (remaining.length > 0) {
      // Timed out, or the consumer stopped. Seeding goes on; what was consumed still needs the
      // index refresh before it is searchable.
      await sleep(refreshMs);
      return { waitedMs: Date.now() - start, usedFallback: false, settled: false, outstanding: remaining.length };
    }
  }
  await sleep(refreshMs);
  return { waitedMs: Date.now() - start, usedFallback: false, settled: true, outstanding: 0 };
}

// ── Cross-worker artifact locking ────────────────────────────────────────────

/**
 * Live holders refresh the lock mtime on this interval. Must be well below
 * LOCK_STALE_MS so a healthy producer never looks crashed to followers.
 */
const LOCK_HEARTBEAT_MS = 10_000;
/**
 * If a lock file is older than this with its artifact still missing, its
 * holder is assumed to have crashed (missed several heartbeats); another
 * worker reclaims it rather than wedging the whole run.
 */
const LOCK_STALE_MS = 45_000;
const LOCK_POLL_MS = 500;
/**
 * How long a follower will wait for another worker's artifact before giving up. A seeding holder
 * can spend up to 120s in waitForSeededWritesToSettle after its ingest, so this leaves it two
 * minutes for the ingest itself, and stays under the seeding fixture's 300s timeout.
 */
const LOCK_WAIT_TIMEOUT_MS = 240_000;

function newLockToken(): string {
  return `${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`;
}

/** Renew mtime while we hold the lock so slow-but-live producers aren't stolen. */
function startLockHeartbeat(lockPath: string, token: string): NodeJS.Timeout {
  const heartbeat = setInterval(() => {
    try {
      if (fs.readFileSync(lockPath, 'utf-8') !== token) return;
      const now = new Date();
      fs.utimesSync(lockPath, now, now);
    } catch {
      // Lock gone or raced — produce()'s finally will no-op the release.
    }
  }, LOCK_HEARTBEAT_MS);
  heartbeat.unref();
  return heartbeat;
}

/** Remove the lock only if we still own it — never delete a reclaimer's lock. */
function releaseLockIfOwned(lockPath: string, token: string): void {
  try {
    if (fs.readFileSync(lockPath, 'utf-8') !== token) return;
    fs.rmSync(lockPath, { force: true });
  } catch {
    // Already gone.
  }
}

/**
 * Atomically claims responsibility for producing `artifactPath` across
 * concurrent worker processes sharing the same filesystem (workers_per_shard
 * > 1, or fullyParallel scheduling two files/describe-blocks that share a
 * seed routine onto different workers). `fs.existsSync` + later
 * `fs.writeFileSync` is a check-then-act race: two callers can both observe
 * "absent" before either has written, and both duplicate the work.
 * `fs.openSync(lockPath, 'wx')` is atomic exclusive create -- exactly one
 * caller can win it -- so only the winner produces the artifact while
 * everyone else polls for it instead.
 *
 * Ownership is a token written into the lock file; the holder heartbeats
 * mtime during `produce()` so LOCK_STALE_MS reclaim cannot steal a live
 * producer, and `finally` only deletes the lock when the token still matches
 * (so a finishing holder cannot clobber a reclaimer's lock).
 */
export async function withArtifactLock(artifactPath: string, produce: () => Promise<void>): Promise<void> {
  if (fs.existsSync(artifactPath)) return;

  const lockPath = `${artifactPath}.lock`;
  fs.mkdirSync(path.dirname(lockPath), { recursive: true });
  const deadline = Date.now() + LOCK_WAIT_TIMEOUT_MS;

  for (;;) {
    if (fs.existsSync(artifactPath)) return;

    let fd: number | undefined;
    try {
      fd = fs.openSync(lockPath, 'wx');
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'EEXIST') throw err;
    }

    if (fd !== undefined) {
      const token = newLockToken();
      try {
        fs.writeFileSync(fd, token);
      } finally {
        fs.closeSync(fd);
      }
      const heartbeat = startLockHeartbeat(lockPath, token);
      try {
        if (!fs.existsSync(artifactPath)) {
          await produce();
        }
      } finally {
        clearInterval(heartbeat);
        releaseLockIfOwned(lockPath, token);
      }
      return;
    }

    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting for '${artifactPath}' to be produced by another worker (lock: ${lockPath})`);
    }

    try {
      const age = Date.now() - fs.statSync(lockPath).mtimeMs;
      if (age > LOCK_STALE_MS) fs.rmSync(lockPath, { force: true });
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      // Lock file was removed between the acquisition attempt and stat/rm; re-poll.
    }

    await new Promise<void>((resolve) => setTimeout(resolve, LOCK_POLL_MS));
  }
}

/** Write JSON atomically: readers never observe a partially-written file. */
export function writeJsonAtomic(filePath: string, data: unknown): void {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  const tmpPath = `${filePath}.tmp-${process.pid}`;
  fs.writeFileSync(tmpPath, JSON.stringify(data, null, 2));
  fs.renameSync(tmpPath, filePath);
}

// ── Types ─────────────────────────────────────────────────────────────────────

export interface Mcp {
  entityUrn?: string;
  proposedSnapshot?: Record<string, { urn?: string }>;
  [key: string]: unknown;
}

// ── MCP normalisation ─────────────────────────────────────────────────────────

/** Recursively remove keys whose value is null or undefined. */
export function stripNulls(obj: unknown): unknown {
  if (obj === null || obj === undefined) return undefined;
  if (Array.isArray(obj)) return obj.map(stripNulls).filter((v) => v !== undefined);
  if (typeof obj === 'object') {
    const result: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(obj as Record<string, unknown>)) {
      if (v !== null && v !== undefined) result[k] = stripNulls(v);
    }
    return result;
  }
  return obj;
}

/**
 * Normalise an MCP before sending to GMS:
 *  1. Strip all null/undefined fields so RestLi doesn't reject explicit nulls on optional fields.
 *  2. Convert `aspect.json: {...}` shorthand to the required GenericAspect format
 *     `aspect: { value: "...", contentType: "application/json" }`.
 */
export function normalizeMcp(mcp: Mcp): Mcp {
  const stripped = stripNulls(mcp) as Mcp;
  const aspect = (stripped as Record<string, unknown>).aspect as Record<string, unknown> | undefined;
  if (aspect && 'json' in aspect && aspect.json !== undefined) {
    (stripped as Record<string, unknown>).aspect = {
      value: JSON.stringify(aspect.json),
      contentType: 'application/json',
    };
  }

  // Strip nulls from the embedded JSON string in aspect.value.
  // Top-level null-stripping misses nulls inside the value string (e.g. auditStamp.impersonator: null).
  const normalizedAspect = (stripped as Record<string, unknown>).aspect as Record<string, unknown> | undefined;
  if (normalizedAspect && typeof normalizedAspect.value === 'string') {
    try {
      normalizedAspect.value = JSON.stringify(stripNulls(JSON.parse(normalizedAspect.value)));
    } catch {
      // not valid JSON — leave as-is
    }
  }

  return stripped;
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/**
 * Extract the entity URN from an MCP, supporting both the newer `entityUrn`
 * field and the older `proposedSnapshot` envelope format.
 */
export function extractUrn(mcp: Mcp): Urn {
  if (mcp.entityUrn) return mcp.entityUrn;
  if (mcp.proposedSnapshot) {
    const snapshot = Object.values(mcp.proposedSnapshot)[0];
    if (snapshot?.urn) return snapshot.urn;
  }
  throw new Error(`Unable to extract URN from MCP: ${JSON.stringify(mcp).slice(0, 120)}`);
}

/**
 * Poll the GMS REST entities endpoint until each URN is reachable or `timeout`
 * elapses. Throws if any entity is still absent after the deadline.
 *
 * Using the REST endpoint (rather than GraphQL) keeps this utility independent
 * of entity type and avoids GraphQL schema differences across DataHub versions.
 */
export async function waitForSync(
  request: APIRequestContext,
  gmsUrl: string,
  urns: Urn[],
  gmsToken?: string,
  timeout: number = 30_000,
): Promise<void> {
  const headers: Record<string, string> = gmsToken ? { Authorization: `Bearer ${gmsToken}` } : {};

  const deadline = Date.now() + timeout;

  for (const urn of urns) {
    let found = false;

    while (!found && Date.now() < deadline) {
      try {
        const response = await request.get(`${gmsUrl}/entities/${encodeURIComponent(urn)}`, {
          headers,
          failOnStatusCode: false,
        });
        if (response.ok()) {
          found = true;
          continue;
        }
      } catch {
        // entity not yet indexed — retry
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 500));
    }

    if (!found) {
      throw new Error(`Timeout: entity ${urn} not indexed after ${timeout}ms`);
    }
  }

  // Extra buffer to allow the search index to catch up.
  await new Promise<void>((resolve) => setTimeout(resolve, 2_000));
}
