package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import java.util.List;
import org.testng.annotations.Test;

public class RetiredTombstoneKeysTest {

  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);
  private static final RetiredTombstone OLD_ASPECT =
      RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of());

  @Test
  public void testMatchesListedKeysIgnoringCaseAndSpaces() {
    RetiredTombstoneKeys keys =
        RetiredTombstoneKeys.parse("paused", " Constraint , ,DATASET.OLDASPECT", false);

    assertTrue(keys.contains(CONSTRAINT));
    assertTrue(keys.contains(OLD_ASPECT));
    assertFalse(keys.contains(RetiredTombstone.ofEntityType("other", false)));
  }

  @Test
  public void testAnEmptySettingListsNothing() {
    assertFalse(RetiredTombstoneKeys.parse("paused", null, true).contains(CONSTRAINT));
    assertFalse(RetiredTombstoneKeys.parse("paused", "  ", true).contains(CONSTRAINT));
    assertFalse(RetiredTombstoneKeys.none("paused").contains(CONSTRAINT));
  }

  @Test
  public void testAllNamesEveryTombstoneOnlyWhereAllowed() {
    assertTrue(RetiredTombstoneKeys.parse("force", "ALL", true).contains(OLD_ASPECT));
    assertTrue(RetiredTombstoneKeys.parse("force", "constraint,all", true).contains(OLD_ASPECT));
    assertFalse(RetiredTombstoneKeys.parse("paused", "all", false).contains(OLD_ASPECT));
    assertTrue(
        RetiredTombstoneKeys.parse("paused", "all", false)
            .contains(RetiredTombstone.ofEntityType("all", false)));
  }
}
