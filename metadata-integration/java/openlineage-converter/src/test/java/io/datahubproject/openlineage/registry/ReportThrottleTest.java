package io.datahubproject.openlineage.registry;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import java.util.concurrent.atomic.AtomicLong;
import org.testng.annotations.Test;

public class ReportThrottleTest {

  private static final long HOUR = 3_600_000L;

  @Test
  public void aMessageIsReportedOnceAWindow() {
    AtomicLong now = new AtomicLong(0);
    ReportThrottle throttle = new ReportThrottle(HOUR, 10, now::get);

    assertTrue(throttle.shouldReport("drift|a"));
    assertFalse(throttle.shouldReport("drift|a"));
    assertTrue(throttle.shouldReport("drift|b"));

    // A long-running GMS says it again once the window has passed, instead of never.
    now.addAndGet(HOUR);
    assertTrue(throttle.shouldReport("drift|a"));
  }

  @Test
  public void aFullThrottleMakesRoomOnceOldReportsExpire() {
    AtomicLong now = new AtomicLong(0);
    ReportThrottle throttle = new ReportThrottle(HOUR, 2, now::get);
    throttle.shouldReport("a");
    throttle.shouldReport("b");

    assertFalse(throttle.shouldReport("c"));

    now.addAndGet(HOUR);
    assertTrue(throttle.shouldReport("c"));
  }
}
