/**
 * Unit checks for the seed settle wait. No browser and no DataHub: the request context is a
 * stub that returns canned detailed-lag envelopes.
 */

import type { APIRequestContext } from '@playwright/test';
import { test, expect } from '../../fixtures/unit-test';
import { readPartitionOffsets, waitForSeededWritesToSettle } from '../../helpers/seeder-utils';
import { DomainTag } from '../../utils/test-tags';

const GROUP = 'generic-mae-consumer-job-client';
const TOPIC = 'MetadataChangeLog_Versioned_v1';
const FAST = { timeoutMs: 5_000, stallMs: 100, pollMs: 5, fallbackMs: 0, refreshMs: 0 };

function stubApi(read: (endpoint: string) => unknown): APIRequestContext {
  return {
    get: async (url: string) => {
      const body = read(/messaging\/([^/]+)\/consumer/.exec(url)?.[1] ?? '');
      return { ok: () => true, json: async () => body };
    },
  } as unknown as APIRequestContext;
}

const envelope = (offset: unknown, lag: unknown) => ({
  consumerGroups: { [GROUP]: { [TOPIC]: { partitions: { '0': { offset, lag } } } } },
});

/** A consumer whose committed offset moves `step` per read while new writes keep `lag` constant. */
function consumer({ step, lag }: { step: number; lag: number }): (endpoint: string) => unknown {
  const reads = new Map<string, number>();
  return (endpoint) => {
    const n = reads.get(endpoint) ?? 0;
    reads.set(endpoint, n + 1);
    return envelope(100 + step * n, lag);
  };
}

test.describe('readPartitionOffsets', () => {
  test('reads each partition offset and lag', { tag: [DomainTag.PlatformInternal] }, async () => {
    const offsets = await readPartitionOffsets(
      stubApi(() => envelope(7, 3)),
      'http://gms',
      'mcl',
    );
    expect(offsets).toEqual(new Map([[`${GROUP}/${TOPIC}/0`, { offset: 7, lag: 3 }]]));
  });

  test(
    'treats an envelope without groups, topics or partitions as unknown',
    { tag: [DomainTag.PlatformInternal] },
    async () => {
      for (const body of [
        {},
        { consumerGroups: {} },
        { consumerGroups: { [GROUP]: {} } },
        { consumerGroups: { [GROUP]: { [TOPIC]: {} } } },
      ]) {
        expect(
          await readPartitionOffsets(
            stubApi(() => body),
            'http://gms',
            'mcl',
          ),
        ).toBeNull();
      }
    },
  );

  test('treats a partition without offset or lag as unknown', { tag: [DomainTag.PlatformInternal] }, async () => {
    expect(
      await readPartitionOffsets(
        stubApi(() => envelope(null, 3)),
        'http://gms',
        'mcl',
      ),
    ).toBeNull();
    expect(
      await readPartitionOffsets(
        stubApi(() => envelope(7, null)),
        'http://gms',
        'mcl',
      ),
    ).toBeNull();
  });
});

test.describe('waitForSeededWritesToSettle', () => {
  test(
    'settles once its checkpoint is consumed, though others keep writing',
    { tag: [DomainTag.PlatformInternal] },
    async () => {
      // Lag never reaches zero, which kept the old total-lag wait from ever settling.
      const result = await waitForSeededWritesToSettle(stubApi(consumer({ step: 10, lag: 50 })), 'http://gms', FAST);
      expect(result).toMatchObject({ settled: true, usedFallback: false, outstanding: 0 });
    },
  );

  test(
    'keeps waiting past the stall window while the backlog drains',
    { tag: [DomainTag.PlatformInternal] },
    async () => {
      // 60 reads of 5ms each to pass the checkpoint: far longer than stallMs, but always advancing.
      const result = await waitForSeededWritesToSettle(stubApi(consumer({ step: 1, lag: 60 })), 'http://gms', {
        ...FAST,
        stallMs: 30,
      });
      expect(result.settled).toBe(true);
    },
  );

  test('stops when the consumer stops advancing', { tag: [DomainTag.PlatformInternal] }, async () => {
    const result = await waitForSeededWritesToSettle(stubApi(consumer({ step: 0, lag: 5 })), 'http://gms', FAST);
    expect(result).toMatchObject({ settled: false, usedFallback: false, outstanding: 1 });
    expect(result.waitedMs).toBeLessThan(FAST.timeoutMs);
  });

  test('falls back to the fixed wait when offsets cannot be read', { tag: [DomainTag.PlatformInternal] }, async () => {
    const result = await waitForSeededWritesToSettle(
      stubApi(() => ({})),
      'http://gms',
      FAST,
    );
    expect(result).toMatchObject({ settled: false, usedFallback: true });
  });
});
