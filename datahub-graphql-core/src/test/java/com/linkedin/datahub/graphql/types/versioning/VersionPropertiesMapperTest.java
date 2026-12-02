package com.linkedin.datahub.graphql.types.versioning;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import org.testng.annotations.Test;

public class VersionPropertiesMapperTest {

  private static VersionProperties props(final String tag, final boolean isSnapshot) {
    return new VersionProperties()
        .setVersionSet(UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)"))
        .setVersion(new VersionTag().setVersionTag(tag))
        .setIsSnapshot(isSnapshot)
        .setSortId("AAAAAAAA");
  }

  @Test
  public void testLiveEntityIsHeadAndNotSnapshot() {
    final var result =
        VersionPropertiesMapper.map(null, props(VersionSnapshotMarker.HEAD_LABEL, false));

    assertTrue(result.getIsHead());
    assertFalse(result.getIsSnapshot());
  }

  @Test
  public void testSnapshotIsNotHead() {
    final var result = VersionPropertiesMapper.map(null, props("1.2.0", true));

    assertFalse(result.getIsHead());
    assertTrue(result.getIsSnapshot());
  }

  @Test
  public void testHeadLabelInAnOrdinarySetIsNotHead() {
    final var result =
        VersionPropertiesMapper.map(
            null, props(VersionSnapshotMarker.HEAD_LABEL, false).setIsLatest(true));

    assertFalse(result.getIsHead());
  }
}
