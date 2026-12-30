// Playwright configuration for  DataHub E2E tests
import { defineConfig, devices } from '@playwright/test';
import { REDUCED_MOTION } from './utils/constants';

const JUNIT_OPTIONS = { outputFile: 'test-results/junit.xml', embedAnnotationsAsProperties: true };

export default defineConfig({
  testDir: './tests',
  timeout: 60 * 1000,
  fullyParallel: true,
  forbidOnly: !!process.env.CI,
  retries: process.env.CI ? 1 : 0,
  workers: process.env.CI ? 1 : 4,
  // embedAnnotationsAsProperties writes each test's `domains` annotation (utils/test-tags.ts)
  // into the JUnit report, so a failing test names its owning domain.
  reporter: process.env.CI
    ? [['blob'], ['html'], ['junit', JUNIT_OPTIONS], ['line']]
    : [['html'], ['junit', JUNIT_OPTIONS], ['list']],
  use: {
    baseURL: process.env.BASE_URL || 'http://localhost:9002',
    trace: 'retain-on-failure',
    screenshot: 'only-on-failure',
    video: 'retain-on-failure',
    contextOptions: { reducedMotion: REDUCED_MOTION },
    // storageState is intentionally NOT set here.
    // loginFixture in base-test.ts overrides the `context` fixture to manage
    // auth state per-worker: checks .auth/{username}.json, logs in via UI on
    // first run, saves state, reuses on subsequent runs.
    // login-test.ts starts with a clean unauthenticated context for login tests.
  },

  projects: [
    {
      name: 'chromium',
      use: { ...devices['Desktop Chrome'] },
      testIgnore: /.*\.setup\.ts/,
    },
  ],

  webServer: {
    command: 'cd ../../.. && ./gradlew quickstartDebug',
    url: process.env.BASE_URL || 'http://localhost:9002',
    // PLAYWRIGHT_REUSE_SERVER=1 lets the Docker-based CI pipeline start DataHub
    // externally (via run-quickstart.sh) and reuse it, rather than re-launching
    // via quickstartDebug and conflicting on port 9002.
    reuseExistingServer: process.env.PLAYWRIGHT_REUSE_SERVER === '1' || !process.env.CI,
    timeout: 120 * 1000,
  },
});
