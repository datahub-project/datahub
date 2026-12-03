package com.linkedin.metadata.entity.versioning.snapshot;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotPolicyWritableAspects;
import java.util.Optional;
import org.testng.annotations.Test;

public class VersionSnapshotPolicyWritableAspectsTest {

  private static final Urn SNAPSHOT =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.orders~1,PROD)");

  @Test
  public void testInvalidPolicyFallsBackToImplicitWritableAspects() {
    final VersionSnapshotRules provider = mock(VersionSnapshotRules.class);
    when(provider.rule("dataset"))
        .thenThrow(
            new VersionSnapshotException(
                VersionSnapshotException.Code.INVALID_SNAPSHOT_POLICY, "unknown aspect"));

    assertEquals(
        new VersionSnapshotPolicyWritableAspects(() -> provider).writableAspects(SNAPSHOT),
        SnapshotRule.IMPLICIT_WRITABLE_ASPECTS);
  }

  @Test
  public void testTypeWithoutPolicyGetsImplicitWritableAspects() {
    final VersionSnapshotRules provider = mock(VersionSnapshotRules.class);
    when(provider.rule("dataset")).thenReturn(Optional.empty());

    assertEquals(
        new VersionSnapshotPolicyWritableAspects(() -> provider).writableAspects(SNAPSHOT),
        SnapshotRule.IMPLICIT_WRITABLE_ASPECTS);
  }
}
