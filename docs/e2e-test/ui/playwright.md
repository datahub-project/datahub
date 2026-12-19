# DataHub Playwright E2E Tests

Playwright-based end-to-end tests for DataHub, targeting Chromium only.

## Structure

```
e2e-test/ui/playwright/
├── playwright.config.ts          # Playwright configuration
├── fixtures/                     # Modular test fixtures (composed via mergeTests)
│   ├── base-test.ts              # Import for authenticated tests (most tests)
│   ├── login-test.ts             # Import for login UI tests (unauthenticated)
│   ├── unit-test.ts              # Import for framework unit specs (no browser, no DataHub)
│   ├── login.fixture.ts          # Per-worker auth state management
│   ├── logger.fixture.ts         # Winston logger (auto-injected into every test)
│   ├── mocking.fixture.ts        # apiMock fixture for route interception
│   ├── seeding.fixture.ts        # Per-worker test data injection (seedingFixture)
│   └── login.ts                  # Auth file path helpers + GMS token reader
├── pages/                        # Page Object Models
│   ├── base.page.ts              # Base class: screenshot helper, logger/logDir
│   ├── login.page.ts
│   ├── search.page.ts
│   ├── dataset.page.ts
│   ├── business-attribute.page.ts
│   ├── welcome-modal.page.ts
│   ├── incidents.page.ts
│   └── common/
│       ├── searchbar-component.ts
│       └── sidebar-component.ts
├── tests/                        # Test specs, organised by feature
│   ├── auth/
│   ├── login-v2/
│   ├── onboarding/
│   ├── search/
│   ├── business-attributes/
│   └── incidents-v2/
├── helpers/                      # Standalone utility classes
│   ├── cleanup-helper.ts         # CleanupHelper / GlobalCleanupHelper
│   ├── graphql-helper.ts         # GraphQL request helpers (executeQuery, waitForGraphQLResponse)
│   ├── seeder-utils.ts           # Shared extractUrn + waitForSync utilities
│   ├── wait-helper.ts            # Wait strategies
│   └── seeders/                  # Seeder implementations (see seeders/README.md)
│       ├── cli-seeder.ts         # Seed via DataHub CLI (requires datahub CLI on $PATH)
│       ├── graphql-seeder.ts     # Seed via GraphQL API
│       └── rest-seeder.ts        # Seed via GMS REST API
├── factories/                    # Data generation
│   ├── test-data-factory.ts      # URN builders + timestamped name generators
│   ├── mock-response-factory.ts  # Re-exports from mock-responses/ (backward compat)
│   └── mock-responses/           # Per-API GraphQL mock response builders
│       ├── common.ts             # Shared types + generic error/success builders
│       ├── search.ts             # Search response builders
│       ├── dataset.ts            # Dataset response builders
│       └── index.ts              # Barrel re-export
├── data/
│   └── users.ts                  # Test user definitions (users)
└── utils/                        # Shared constants and utilities
    ├── constants.ts              # Timeouts, routes, entity types, data sources
    ├── cleanup.ts                # ScopedCleanup + deleteEntities helpers
    ├── test-data.ts              # RestFeatureDataLoader for on-demand data injection
    ├── logger.ts                 # createLogger factory (Winston)
    ├── api-mock.ts               # PageApiMocker class
    └── random.ts                 # withTimestamp, withRandomSuffix helpers
```

## Getting Started

### Prerequisites

- Node.js >= 22.0.0
- DataHub running at `http://localhost:9002` (or set `BASE_URL`)

### Installation

```bash
cd e2e-test/ui/playwright
yarn install
yarn playwright install chromium
```

### Running Tests

```bash
# All tests
yarn playwright test

# Headed (see browser)
yarn playwright test --headed

# Interactive UI mode
yarn playwright test --ui

# Debug mode (step through)
yarn playwright test --debug

# Specific suite
yarn playwright test tests/search/
yarn playwright test tests/business-attributes/

# Specific test file
yarn playwright test tests/search/search-filters.spec.ts

# Specific test by name
yarn playwright test --grep "should login successfully"

# View HTML report after a run
yarn playwright show-report
```

## Writing Tests

### Choosing the right fixture

| Test type                                                                    | Import                      |
| ---------------------------------------------------------------------------- | --------------------------- |
| Needs an authenticated session (search, entities, business-attributes, etc.) | `../../fixtures/base-test`  |
| Tests the login UI itself (unauthenticated context)                          | `../../fixtures/login-test` |
| Checks a framework helper against stubs (no browser, no DataHub)             | `../../fixtures/unit-test`  |

Never import directly from `@playwright/test` in spec files.

### Authenticated test (base-test)

Authentication is handled automatically per worker by `loginFixture`.
No explicit login step is needed in `beforeEach`.

```typescript
import { test, expect } from '../../fixtures/base-test';
import { SearchPage } from '../../pages/search-page';

test.describe('Search', () => {
  let searchPage: SearchPage;

  test.beforeEach(async ({ page, logger, logDir }) => {
    searchPage = new SearchPage(page, logger, logDir);
    await searchPage.navigateToHome();
  });

  test('should return results for wildcard query', async () => {
    await searchPage.searchAndWait('*', 3000);
    await searchPage.expectHasResults();
  });
});
```

### Login UI test (login-test)

```typescript
import { test, expect } from '../../fixtures/login-test';

test.describe('Login', () => {
  test('should reject invalid credentials', async ({ loginPage }) => {
    await loginPage.navigateToLogin();
    await loginPage.login('bad', 'creds');
    await loginPage.expectLoginError();
  });
});
```

### Route mocking (apiMock)

Destructure `apiMock` to activate route interception for a test:

```typescript
import { test, expect } from '../../fixtures/base-test';

test('renders with feature flag enabled', async ({ page, apiMock }) => {
  await apiMock.setFeatureFlags({ themeV2Enabled: true });
  await page.goto('/');
  // ...
});
```

### Switching test users

`base-test` defaults to the `admin` user. Override per suite:

```typescript
import { test } from '../../fixtures/base-test';
import { users } from '../../fixtures/users';

test.use({ user: users.reader });

test('reader cannot edit', async ({ page }) => {
  /* ... */
});
```

### Tags and owning domains

Tags live in [`utils/test-tags.ts`](https://github.com/datahub-project/datahub/blob/master/e2e-test/ui/playwright/utils/test-tags.ts):

| Tag              | Meaning                                                                                    |
| ---------------- | ------------------------------------------------------------------------------------------ |
| `@p0`            | Critical path; the tests to run first, e.g. on every PR                                    |
| `@domain:<name>` | Owning product domain (`DomainTag`); required on every test, written into the JUnit report |

Add tags as a plain array. Every test carries its owning domain:

```typescript
import { DomainTag, TestTag } from '../../utils/test-tags';

test('create a secret', { tag: [TestTag.P0, DomainTag.Ingestion] }, async () => {
  /* ... */
});

test('renders the lineage graph', { tag: [DomainTag.Catalog] }, async () => {
  /* ... */
});
```

The domain fixture (`fixtures/domain.fixture.ts`) writes each test's `@domain:*` tags into the JUnit report as a `domains` property.

In a `test.describe.configure({ mode: 'serial' })` block, tag the `test.describe`, not a single test, so `--grep @p0` never runs one step of a chain without the steps before it. `.github/scripts/check_playwright_p0.py` (lint and pre-commit) enforces this, and CI fails when a test has no domain tag.

```bash
npx playwright test --grep @p0               # all P0 tests
npx playwright test --grep @domain:observe   # one domain
```

### Catalog matrix specs

`tests/catalog-matrix/` holds one spec per catalog edit flow. Each spec loops over `CORE_ENTITIES` in
`tests/catalog-matrix/entity-matrix.ts`, so the flow runs on every core entity type against a real
GMS, one test per type. Every entry is its own seeded entity (`tests/catalog-matrix/fixtures/data.json`),
so the per-type tests can run in parallel without racing when more than one worker is configured, and
a test rewrites the aspect it mutates before it starts. To cover another entity type, add its key to
`CoreEntityKey`, a row to the table and its MCPs to the seed file; to cover another flow, add a spec
that loops the table. Page objects for these specs locate by test id wherever the app renders one,
with any exception justified inline next to its `eslint-disable` comment. Each spec calls
`expectNoRawIdentifiers` (`helpers/raw-identifier-helper.ts`) after a page renders or a modal opens,
so a URN, GUID or URL escape shown where a name belongs fails the test.

### What runs on a PR (P0 tier)

The `Plan Playwright P0 tier` job in `docker-unified.yml` works out which tests a PR needs (`.github/scripts/plan_playwright_tier.py`):

- every `@p0` test;
- every test Playwright's `--only-changed` says the PR affects: a spec it adds or edits, or one that loads anything it edits (page objects, helpers, utils, through imports, aliases or `require`);
- every spec that seeds from a `tests/<feature>/fixtures/data.json` the PR edits: the specs in `tests/<feature>/`, plus any spec listed for that feature in `SEED_BORROWERS` in `.github/scripts/plan_playwright_tier.py`.

Seed data is read from disk, so `--only-changed` can't see it. A spec's `featureName` must therefore be a literal naming its own directory, or the spec must be listed in `SEED_BORROWERS`; `check_playwright_p0.py` (pre-commit and lint CI) fails otherwise.

The full suite runs instead when a change can't be mapped to tests: the Playwright config, package files, global seed data (`test-data/`), any other JSON under `tests/`, seed data no listed spec uses, or the tier's own CI wiring. It also runs when Playwright can't list the tests, for example because a spec imports a helper the PR deleted. Files no test loads, such as docs or types-only modules, select no extra tests.

The tier is on when the `PLAYWRIGHT_P0_SMOKE` repo variable is `true` and the PR has neither `run-all-tests` nor `run-all-tests:playwright`. Each shard then runs its share of the selection as a Playwright `--test-list`, on as many shards as the full suite uses (fewer only when the selection has fewer spec files), and the plan job's summary lists each selected spec and why. Otherwise the full suite runs (shadow mode) and the report job's summary lists any failing test the tier would have skipped. Pushes to `master` always run the full suite.

## Page Objects

Page objects live in `pages/` and extend `BasePage`. All constructors accept
optional `logger` and `logDir` for structured logging and screenshots.

```typescript
import { Page, Locator } from '@playwright/test';
import { BasePage } from './base-page';
import { DataHubLogger } from '../utils/logger';

export class FeaturePage extends BasePage {
  readonly submitButton: Locator;

  constructor(page: Page, logger?: DataHubLogger, logDir?: string) {
    super(page, logger, logDir);
    this.submitButton = page.locator('[data-testid="feature-submit"]');
  }

  async submit(): Promise<void> {
    await this.submitButton.click();
  }
}
```

**Rules:**

- All selectors must be `readonly` properties, never inline in spec files.
- Page objects are instantiated in `beforeEach`, not registered as fixtures.
- Use `data-testid` attributes first; role selectors second; text selectors as a last resort.

## Data Seeding

Test data is injected via `seedingFixture`, which mirrors the `loginFixture` pattern — state is tracked in a flag file on disk so seeding only happens **once per worker per feature per run**.

### How it works

1. Suite opts in by setting `featureName` at the describe level.
2. Fixture checks `.seeded/{featureName}.json`. If present → skip.
3. If absent → reads `tests/{featureName}/fixtures/data.json`, POSTs each MCP to the GMS REST API, writes the state file.
4. All subsequent workers find the state file and skip ingestion.

### Usage

```typescript
import { test, expect } from '../../fixtures/base-test';

// Set at file/describe level — seeds from tests/search/fixtures/data.json
test.use({ featureName: 'search' });

test.describe('Search', () => {
  test('results exist', async ({ page }) => {
    // Data is guaranteed to be present
  });
});
```

### Data file convention

```
test-data/data.json                      ← global data, seeded before every suite's own data
tests/{featureName}/fixtures/data.json   ← MCP array (entityUrn / aspectName / aspect.json)
.seeded/{featureName}.json               ← auto-generated state file (gitignored)
```

Fixtures are MCP-only: legacy `proposedSnapshot` (MCE) entries are rejected. Seeding fails, listing the URN of
every record GMS rejects, for the global data and for feature data alike. To convert an old MCE fixture, run from
`e2e-test/ui/playwright` with a venv that has the `datahub` library:

```bash
../../../metadata-ingestion/venv/bin/python scripts/mce_to_mcp.py tests/{featureName}/fixtures/data.json
```

### Skip seeding (pre-seeded local stack)

```bash
PW_NO_SEED=1 npx playwright test
```

### Force re-ingestion

```bash
rm -rf .seeded/
```

## Authentication Architecture

`loginFixture` (in `fixtures/login.fixture.ts`) overrides Playwright's built-in
`context` fixture. On first run for a worker it performs a full UI login and
saves the session to `.auth/{username}.json`. On subsequent runs it reuses the
saved file — no round-trip to the server.

`base-test` composes `loginFixture` via `mergeTests`, so every test that
imports from `base-test` gets an authenticated page automatically.

`login-test` composes the logger and mocking fixtures but intentionally does
**not** include `loginFixture`, giving tests a clean unauthenticated context.

## Logging

`logger` and `logDir` fixtures are auto-injected into every test (they use
`auto: true`). In CI, logs are written to per-test files under
`test-results/<test>/logs/`. Page objects receive logger and logDir via their
constructor and use them for structured output and screenshots.

## Data Factories

Use `TestDataFactory` to build URNs and `withTimestamp` / `withRandomSuffix`
from `utils/random.ts` for unique, time-sortable test data names:

```typescript
import { TestDataFactory } from '../../factories/test-data-factory';

const name = TestDataFactory.generateTestDatasetName();
// → 'test_dataset_20260409_143022'

const urn = TestDataFactory.createDatasetUrn('hive', name);
// → 'urn:li:dataset:(urn:li:dataPlatform:hive,test_dataset_20260409_143022,PROD)'
```

## Mock Responses

Typed GraphQL response builders live in `factories/mock-responses/`. Import
the named functions directly, or from the barrel `index.ts`:

```typescript
import { createSearchResponse } from '../../factories/mock-responses/search';
import { createErrorResponse } from '../../factories/mock-responses/common';

const ok = createSearchResponse([], 0);
// → { status: 200, body: { data: { search: { searchResults: [], total: 0 } } } }

const err = createErrorResponse('not found', 'NOT_FOUND');
// → { status: 200, body: { errors: [{ message: "not found", ... }] } }
```

Add new per-API builders in the appropriate sub-module under `factories/mock-responses/`.

## Cleanup

For test-scoped cleanup, use `CleanupHelper`. For broad pre-run cleanup of all
test entities, use `GlobalCleanupHelper` (setup scripts only):

```typescript
import { CleanupHelper } from '../../helpers/cleanup-helper';

test.afterAll(async ({ page }) => {
  const cleanup = new CleanupHelper(page);
  await cleanup.deleteEntities(createdUrns);
});
```

`namePattern` is mandatory in `deleteEntitiesByType` to prevent accidental
deletion of all entities of a type.

## CI/CD

- Single Chromium project, 1 retry on failure.
- JUnit report written to `test-results/junit.xml`.
- Screenshots and traces captured on failure.
- Single worker (`workers: 1`) in CI for stable ordering.
- The `docker-free:playwright` label on a pull request also runs the suite on the Docker-free stack
  (the Docker-free lane of `.github/workflows/e2e-tests.yml`, in `docker-free-e2e.yml`), in 8 shards. That stack starts with `--job playwright`,
  which applies the `smoke-test/env` layer and then `env/` in this folder (see `env/README.md`).
  To reproduce a shard locally: `scripts/dev/datahub-dev.sh start --local --job playwright --no-frontend`,
  `scripts/dev/datahub-dev.sh frontend --local --preview --build --detach`,
  `eval "$(scripts/dev/datahub-dev.sh shell-env --tests)"`, then
  `BASE_URL=$DATAHUB_FRONTEND_URL GMS_URL=$DATAHUB_GMS_URL PLAYWRIGHT_REUSE_SERVER=1 PLAYWRIGHT_API_LOGIN=1 yarn playwright test <specs>`.
  `PLAYWRIGHT_API_LOGIN=1` makes the login and seeding fixtures log in with `POST /logIn` instead of the
  login page (`fixtures/api-login.ts`), because the Docker-free frontend never reaches `networkidle`
  after a UI login. The lane also sets `DATAHUB_GMS_TOKEN` to the admin token from the stack's
  `stack.json`, which the fixtures reuse instead of minting one.
  The lane runs with `--grep-invert @requires:`. A test that cannot pass on the Docker-free stack
  carries a `Requires` tag from `utils/test-tags.ts`, as pytest tests carry `requires(...)`, so it
  is deselected there and still runs on the Docker lane. `Requires.DockerFreeInvestigation` marks a
  failure whose cause is not known yet; remove it once the cause is fixed.
