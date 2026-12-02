package com.linkedin.datahub.graphql.types.versioning;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.UrnUtils;
import org.testng.annotations.Test;

public class VersionPropertiesMapperTest {

  private static VersionProperties props(final boolean isSnapshot) {
    return new VersionProperties()
        .setVersionSet(UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)"))
        .setVersion(new VersionTag().setVersionTag("1.2.0"))
        .setIsSnapshot(isSnapshot)
        .setSortId("AAAAAAAA");
  }

  @Test
  public void testSnapshotFlagIsMapped() {
    assertTrue(VersionPropertiesMapper.map(null, props(true)).getIsSnapshot());
    assertFalse(VersionPropertiesMapper.map(null, props(false)).getIsSnapshot());
  }
}
