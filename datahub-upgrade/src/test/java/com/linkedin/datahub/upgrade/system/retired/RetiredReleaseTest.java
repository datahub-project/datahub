package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.util.Optional;
import org.testng.annotations.Test;

public class RetiredReleaseTest {

  @Test
  public void testReadsTheMajorMinorOfAVersion() {
    assertEquals(RetiredRelease.ofVersion("v2.5.3"), Optional.of(new RetiredRelease(2, 5)));
    assertEquals(RetiredRelease.ofVersion("2.5.3"), Optional.of(new RetiredRelease(2, 5)));
    assertEquals(
        RetiredRelease.ofVersion(" v1.3.0-cloud-rc1 "), Optional.of(new RetiredRelease(1, 3)));
    assertEquals(RetiredRelease.ofVersion("v2.5"), Optional.of(new RetiredRelease(2, 5)));
  }

  @Test
  public void testAVersionThatNamesNoReleaseCantBeRead() {
    assertTrue(RetiredRelease.ofVersion(null).isEmpty());
    assertTrue(RetiredRelease.ofVersion("").isEmpty());
    assertTrue(RetiredRelease.ofVersion("0.0.0").isEmpty());
    assertTrue(RetiredRelease.ofVersion("0.0.0-dev").isEmpty());
    assertTrue(RetiredRelease.ofVersion("head").isEmpty());
    assertTrue(RetiredRelease.ofVersion("v2").isEmpty());
    assertTrue(RetiredRelease.ofVersion("v2.5x").isEmpty());
  }

  @Test
  public void testParsesOnlyARecordedRelease() {
    assertEquals(RetiredRelease.parse("2.5"), Optional.of(new RetiredRelease(2, 5)));
    assertEquals(
        RetiredRelease.parse(new RetiredRelease(10, 0).toString()),
        Optional.of(new RetiredRelease(10, 0)));
    assertTrue(RetiredRelease.parse(null).isEmpty());
    assertTrue(RetiredRelease.parse("2.5.3").isEmpty());
    assertTrue(RetiredRelease.parse("garbage").isEmpty());
  }

  @Test
  public void testOrdersByMajorThenMinorNumerically() {
    assertTrue(new RetiredRelease(2, 10).compareTo(new RetiredRelease(2, 9)) > 0);
    assertTrue(new RetiredRelease(3, 0).compareTo(new RetiredRelease(2, 99)) > 0);
    assertEquals(new RetiredRelease(2, 5).compareTo(new RetiredRelease(2, 5)), 0);
  }
}
