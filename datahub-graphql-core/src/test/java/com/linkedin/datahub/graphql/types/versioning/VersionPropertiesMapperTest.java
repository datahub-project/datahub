package com.linkedin.datahub.graphql.types.versioning;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.UrnUtils;
import org.testng.annotations.Test;

public class VersionPropertiesMapperTest {

  private static VersionProperties props(final boolean isSnapshot) {
    return props("1.2.0").setIsSnapshot(isSnapshot);
  }

  private static VersionProperties props(final String label) {
    return new VersionProperties()
        .setVersionSet(UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)"))
        .setVersion(new VersionTag().setVersionTag(label))
        .setSortId("AAAAAAAA");
  }

  @Test
  public void testSnapshotFlagIsMapped() {
    assertTrue(VersionPropertiesMapper.map(null, props(true)).getIsSnapshot());
    assertFalse(VersionPropertiesMapper.map(null, props(false)).getIsSnapshot());
  }

  @Test
  public void testHeadIsTheVersionLabelledHead() {
    assertTrue(VersionPropertiesMapper.map(null, props("HEAD")).getIsHead());
    assertFalse(VersionPropertiesMapper.map(null, props("1.2.0")).getIsHead());
  }
}
