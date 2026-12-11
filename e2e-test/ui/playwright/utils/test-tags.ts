/**
 * Tag and annotation vocabulary for Playwright tests.
 * Single source of truth so every test file references the same values
 * instead of repeating string literals.
 *
 *   test('create a secret', { tag: [TestTag.P0, DomainTag.Ingestion] }, async () => { ... });
 */

/** Playwright test tags. Must start with '@' — Playwright only recognizes tags with that prefix for --grep/--grep-invert. */
export enum TestTag {
  /**
   * Critical path: the tests to run first, e.g. `--grep @p0`. Inside a `mode: 'serial'` describe,
   * tag the describe, never a single test, so a P0 run never runs half a serial chain (enforced by
   * .github/scripts/check_playwright_p0.py).
   */
  P0 = '@p0',
}

/**
 * Owning product domain, e.g. `--grep @domain:observe`. Every test carries one (enforced by
 * .github/scripts/check_playwright_p0.py); fixtures/domain.fixture.ts writes it into the JUnit
 * report. Values after `@domain:` match smoke-test/utilities/domains.py.
 */
export enum DomainTag {
  Platform = '@domain:platform',
  Observe = '@domain:observe',
  Ingestion = '@domain:ingestion',
  AI = '@domain:ai',
  Catalog = '@domain:catalog',
  PlatformInternal = '@domain:platform_internal',
}

/**
 * What a test needs beyond the Docker-free stack (`datahub-dev.sh start --local`), as the pytest
 * `requires(...)` marker does (smoke-test/utilities/backends.py; values after `@requires:` match its
 * Capability names). The Docker-free lane runs with `--grep-invert @requires:`, so a tagged test is
 * deselected there and still runs on the Docker lane.
 */
export enum Requires {
  /**
   * Passes on Docker, fails on the Docker-free stack for a reason still under investigation.
   * Remove the tag once the cause is fixed or given a real capability.
   */
  DockerFreeInvestigation = '@requires:docker_free_investigation',
}

/** `annotation.type` values for test metadata (not --grep-filterable). */
export enum AnnotationType {
  /**
   * JSON array of owning domains, added by fixtures/domain.fixture.ts — never set by hand. The
   * JUnit reporter writes it as a `domains` property, so CI results can group failures by domain.
   */
  Domains = 'domains',
}
