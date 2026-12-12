package com.linkedin.metadata.entity.versioning;

import static org.testng.Assert.assertThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import org.testng.annotations.Test;

public class BatchResolveResultTest {

  private static final Urn LIVE =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)");
  private static final BatchResolveItem ITEM = new BatchResolveItem(LIVE, "1");

  @Test
  public void testFactoriesBuildValidResults() {
    BatchResolveResult.ok(ITEM, new ResolvedVersion(LIVE, "1", null));
    BatchResolveResult.error(ITEM, VersionSnapshotException.Code.NOT_SNAPSHOTTABLE, "nope");
  }

  @Test
  public void testRejectsBothOrNeitherOutcome() {
    assertThrows(
        IllegalArgumentException.class, () -> new BatchResolveResult(ITEM, null, null, null));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            new BatchResolveResult(
                ITEM,
                new ResolvedVersion(LIVE, "1", null),
                VersionSnapshotException.Code.NOT_FOUND,
                "x"));
  }

  @Test
  public void testRejectsErrorWithoutMessage() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new BatchResolveResult(ITEM, null, VersionSnapshotException.Code.NOT_FOUND, null));
  }
}
