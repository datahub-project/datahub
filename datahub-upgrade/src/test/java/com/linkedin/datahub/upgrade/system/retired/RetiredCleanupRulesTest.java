package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.linkedin.upgrade.RetiredCleanupHistory;
import com.linkedin.upgrade.RetiredCleanupRelease;
import com.linkedin.upgrade.RetiredTombstoneCleanupState;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

/** The wait rule, run over the release sequences a deployment goes through. */
public class RetiredCleanupRulesTest {

  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final List<RetiredTombstone> WITH = List.of(CONSTRAINT);
  private static final List<RetiredTombstone> WITHOUT = List.of();

  @Test
  public void testDoesNotDeleteInTheReleaseThatAddsTheTombstone() {
    RetiredCleanupHistory history = history("v1.0.0", WITHOUT, "v1.1.0", WITH);

    RetiredCleanupRules.Decision decision = decide(history, "v1.1.0");

    assertFalse(decision.passes());
    assertEquals(decision.reason(), "came from release 1.0, which didn't have the tombstone");
    assertEquals(decision.release(), new RetiredRelease(1, 1));
    assertEquals(decision.cameFrom(), new RetiredRelease(1, 0));
    assertEquals(decision.deleteAfter(), new RetiredRelease(1, 1));
  }

  @Test
  public void testDeletesInTheNextRelease() {
    RetiredCleanupHistory history = history("v1.0.0", WITHOUT, "v1.1.0", WITH, "v1.2.0", WITH);

    RetiredCleanupRules.Decision decision = decide(history, "v1.2.0");

    assertTrue(decision.passes());
    assertNull(decision.reason());
    assertEquals(decision.cameFrom(), new RetiredRelease(1, 1));
    assertEquals(decision.deleteAfter(), new RetiredRelease(1, 1));
  }

  @Test
  public void testATombstoneRespelledInADifferentCaseKeepsItsReleasesAndState() {
    RetiredTombstone respelled = RetiredTombstone.ofEntityType("Constraint", false);
    RetiredCleanupHistory history = history("v1.0.0", WITHOUT, "v1.1.0", WITH, "v1.2.0", WITH);

    assertTrue(RetiredCleanupRules.decide(history, "v1.2.0", respelled).passes());
    assertEquals(
        RetiredCleanupRules.stateKey(Map.of("constraint", "settled"), respelled), "constraint");
    assertEquals(RetiredCleanupRules.stateKey(Map.of(), respelled), "Constraint");
  }

  @Test
  public void testARerunOfTheSameVersionAddsNothingAndStillWaits() {
    RetiredCleanupHistory history = history("v1.0.0", WITHOUT, "v1.1.0", WITH);
    RetiredCleanupHistory rerun = RetiredCleanupRules.withRelease(history, "v1.1.0", WITH, 9L);

    assertSame(rerun, history);
    assertEquals(rerun.getReleases().size(), 2);
    assertFalse(decide(rerun, "v1.1.0").passes());
  }

  @Test
  public void testAHotfixBelongsToTheReleaseItFixes() {
    // The hotfix isn't an upgrade from 1.1.0: it came from 1.0, which lacked the tombstone.
    RetiredCleanupHistory waits = history("v1.0.0", WITHOUT, "v1.1.0", WITH, "v1.1.1", WITH);
    assertFalse(decide(waits, "v1.1.1").passes());
    assertEquals(decide(waits, "v1.1.1").cameFrom(), new RetiredRelease(1, 0));

    // A hotfix of the next release still counts as the upgrade from 1.1.
    RetiredCleanupHistory passes =
        history("v1.1.0", WITH, "v1.2.0", WITH, "v1.2.1", WITH, "v1.2.2", WITH);
    assertTrue(decide(passes, "v1.2.2").passes());
    assertEquals(decide(passes, "v1.2.2").cameFrom(), new RetiredRelease(1, 1));
  }

  @Test
  public void testARollbackAndReUpgradeWaitsForARollbackTargetWithTheTombstone() {
    // N-1 -> N -> N-1 -> N: the release it came from is N-1 again, which lacked the tombstone.
    RetiredCleanupHistory history =
        history("v1.0.0", WITHOUT, "v1.1.0", WITH, "v1.0.0", WITHOUT, "v1.1.0", WITH);
    assertFalse(decide(history, "v1.1.0").passes());

    // Skipping a release from N-1 straight to N+1 waits too.
    RetiredCleanupHistory skipped =
        history("v1.0.0", WITHOUT, "v1.1.0", WITH, "v1.0.0", WITHOUT, "v1.2.0", WITH);
    assertFalse(decide(skipped, "v1.2.0").passes());
  }

  @Test
  public void testARollbackToAnEarlierReleaseNeverDeletes() {
    RetiredCleanupHistory history = history("v1.1.0", WITH, "v1.2.0", WITH, "v1.1.0", WITH);

    RetiredCleanupRules.Decision decision = decide(history, "v1.1.0");

    assertFalse(decision.passes());
    assertEquals(decision.reason(), "not an upgrade: came from the later release 1.2");
  }

  @Test
  public void testWaitsWhenTheCurrentVersionCantBeRead() {
    RetiredCleanupHistory history = history("v1.1.0", WITH, "0.0.0", WITH);

    RetiredCleanupRules.Decision decision = decide(history, "0.0.0");

    assertFalse(decision.passes());
    assertNull(decision.release());
    assertNull(decision.deleteAfter());
  }

  @Test
  public void testWaitsWhenTheCurrentVersionIsNotTheNewestEntry() {
    // Recording this version failed, so the history still ends with the previous one.
    assertFalse(decide(history("v1.1.0", WITH), "v1.2.0").passes());
    assertFalse(decide(new RetiredCleanupHistory(), "v1.2.0").passes());
  }

  @Test
  public void testWaitsWithNoEarlierRelease() {
    RetiredCleanupRules.Decision decision =
        decide(history("v1.1.0", WITH, "v1.1.1", WITH), "v1.1.1");

    assertFalse(decision.passes());
    assertEquals(decision.reason(), "no release before 1.1 is recorded");
  }

  @Test
  public void testAnUnreadableEarlierVersionNeverCounts() {
    RetiredCleanupHistory history = history("v1.1.0", WITH, "0.0.0", WITH, "v1.2.0", WITH);

    RetiredCleanupRules.Decision decision = decide(history, "v1.2.0");

    assertFalse(decision.passes());
    assertNull(decision.cameFrom());
  }

  @Test
  public void testRecordsTheReleaseAndTombstonesOfEachVersion() {
    RetiredCleanupHistory history = history("v1.1.3", WITH, "head", WITHOUT);

    RetiredCleanupRelease first = history.getReleases().get(0);
    assertEquals(first.getVersion(), "v1.1.3");
    assertEquals(first.getRelease(), "1.1");
    assertEquals(first.getTombstones(), List.of("constraint"));
    assertEquals(first.getRecordedAtMs(), 0L);
    assertFalse(history.getReleases().get(1).hasRelease());
  }

  @Test
  public void testKeepsOnlyTheNewestReleases() {
    RetiredCleanupHistory history = new RetiredCleanupHistory();
    for (int minor = 0; minor < RetiredCleanupRules.MAX_RELEASES + 5; minor++) {
      history = RetiredCleanupRules.withRelease(history, "v1." + minor + ".0", WITH, minor);
    }

    assertEquals(history.getReleases().size(), RetiredCleanupRules.MAX_RELEASES);
    assertEquals(history.getReleases().get(0).getVersion(), "v1.5.0");
    assertTrue(decide(history, "v1.54.0").passes());
  }

  @Test
  public void testSettlesOnlyAnEmptyScanInALaterUpgradeThanTheFirstDelete() {
    RetiredCleanupRules.Decision passesIn12 =
        decide(history("v1.0.0", WITH, "v1.1.0", WITH, "v1.2.0", WITH), "v1.2.0");
    RetiredTombstoneCleanupState deletedIn11 =
        new RetiredTombstoneCleanupState().setDeletedInRelease("1.1");
    RetiredTombstoneCleanupState deletedIn12 =
        new RetiredTombstoneCleanupState().setDeletedInRelease("1.2");

    assertTrue(RetiredCleanupRules.settles(deletedIn11, passesIn12, true));
    assertFalse(RetiredCleanupRules.settles(deletedIn11, passesIn12, false));
    assertFalse(RetiredCleanupRules.settles(deletedIn12, passesIn12, true));
    assertFalse(RetiredCleanupRules.settles(null, passesIn12, true));
    assertFalse(RetiredCleanupRules.settles(new RetiredTombstoneCleanupState(), passesIn12, true));

    // An override delete in 1.1, then a rollback to 1.0 and an upgrade to 1.2: 1.2 still waits,
    // because its rollback target lacks the tombstone, so its empty scan doesn't settle.
    RetiredCleanupRules.Decision waitsIn12 =
        decide(
            history("v1.0.0", WITHOUT, "v1.1.0", WITH, "v1.0.0", WITHOUT, "v1.2.0", WITH),
            "v1.2.0");
    assertFalse(RetiredCleanupRules.settles(deletedIn11, waitsIn12, true));
  }

  /** A history that records each (version, tombstones) pair in order. */
  private static RetiredCleanupHistory history(Object... versionsAndTombstones) {
    RetiredCleanupHistory history = new RetiredCleanupHistory();
    for (int i = 0; i < versionsAndTombstones.length; i += 2) {
      @SuppressWarnings("unchecked")
      List<RetiredTombstone> tombstones = (List<RetiredTombstone>) versionsAndTombstones[i + 1];
      history =
          RetiredCleanupRules.withRelease(
              copyReleases(history), (String) versionsAndTombstones[i], tombstones, 0L);
    }
    return history;
  }

  private static RetiredCleanupHistory copyReleases(RetiredCleanupHistory history) {
    return new RetiredCleanupHistory().setReleases(history.getReleases());
  }

  private static RetiredCleanupRules.Decision decide(
      RetiredCleanupHistory history, String version) {
    return RetiredCleanupRules.decide(history, version, CONSTRAINT);
  }
}
