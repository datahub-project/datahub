/**
 * Unit checks for the fail-hard seeding contract in ingestMcps. No browser and no DataHub:
 * GMS is a local HTTP stub that rejects every proposal.
 */

import * as fs from 'fs';
import * as http from 'http';
import type { AddressInfo } from 'net';
import * as os from 'os';
import * as path from 'path';
import { test, expect } from '../../fixtures/unit-test';
import { ingestMcps } from '../../fixtures/seeding.fixture';
import { DomainTag } from '../../utils/test-tags';
import type { DataHubLogger } from '../../utils/logger';

const noop = () => {};
const logger: DataHubLogger = { info: noop, warn: noop, error: noop, step: noop };
const URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)';

function writeFixture(entries: unknown[]): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'seed-unit-'));
  const file = path.join(dir, 'data.json');
  fs.writeFileSync(file, JSON.stringify(entries));
  return file;
}

test.describe('ingestMcps', () => {
  test('rejects a fixture that still has proposedSnapshot entries', { tag: [DomainTag.PlatformInternal] }, async () => {
    const file = writeFixture([
      { proposedSnapshot: { 'com.linkedin.metadata.snapshot.DatasetSnapshot': { urn: URN } } },
    ]);
    await expect(ingestMcps('unit', 'token', 'http://127.0.0.1:1', logger, file)).rejects.toThrow(/mce_to_mcp/);
  });

  test('throws naming the URN when GMS rejects a record', { tag: [DomainTag.PlatformInternal] }, async () => {
    const bodies: string[] = [];
    const server = http.createServer((req, res) => {
      let body = '';
      req.on('data', (c) => (body += c));
      req.on('end', () => {
        bodies.push(body);
        res.statusCode = 422;
        res.end('rejected');
      });
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    try {
      const file = writeFixture([
        { entityType: 'dataset', entityUrn: URN, changeType: 'UPSERT', aspectName: 'status', aspect: { json: {} } },
      ]);
      const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
      await expect(ingestMcps('unit', 'token', base, logger, file)).rejects.toThrow(URN);
      // Synchronous ingest, so GMS validates before responding even when it defaults to async.
      expect(JSON.parse(bodies[0]).async).toBe('false');
    } finally {
      server.close();
    }
  });
});
