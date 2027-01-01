package com.linkedin.datahub.graphql.types.common.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.OwnershipSource;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.TestUtils;
import com.linkedin.datahub.graphql.generated.CorpGroup;
import com.linkedin.datahub.graphql.generated.Owner;
import com.linkedin.datahub.graphql.generated.OwnershipSourceType;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class OwnerMapperTest {

  private static final Urn ENTITY_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,my-test,PROD)");

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  private com.linkedin.common.Owner pegasusOwnerFor(String ownerUrn) {
    return new com.linkedin.common.Owner()
        .setOwner(UrnUtils.getUrn(ownerUrn))
        .setType(OwnershipType.TECHNICAL_OWNER);
  }

  @Test
  public void testOwnerOfOtherRegisteredTypeStillMapsAsGroup() {
    // Only entity types the registry doesn't know are skipped; other registered types keep
    // rendering as before.
    Owner result =
        OwnerMapper.map(
            TestUtils.getMockAllowContext(),
            pegasusOwnerFor("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)"),
            ENTITY_URN);
    assertTrue(result.getOwner() instanceof CorpGroup);
  }

  @Test
  public void testASourceTypeFromANewerVersionShowsAsOther() {
    Owner result =
        OwnerMapper.map(
            TestUtils.getMockAllowContext(),
            ownerWithSourceType("VALUE_FROM_NEWER_BUILD"),
            ENTITY_URN);

    assertEquals(result.getSource().getType(), OwnershipSourceType.OTHER);
    assertEquals(result.getSource().getUrl(), "https://example.com/owners");
  }

  @Test
  public void testWithoutToleranceASourceTypeFromANewerVersionFails() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    com.linkedin.common.Owner owner = ownerWithSourceType("VALUE_FROM_NEWER_BUILD");

    assertThrows(
        IllegalArgumentException.class,
        () -> OwnerMapper.map(TestUtils.getMockAllowContext(), owner, ENTITY_URN));
  }

  @Test
  public void testAKnownSourceTypeIsMappedWithAndWithoutTolerance() {
    assertEquals(
        OwnerMapper.map(
                TestUtils.getMockAllowContext(), ownerWithSourceType("DATABASE"), ENTITY_URN)
            .getSource()
            .getType(),
        OwnershipSourceType.DATABASE);

    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    assertEquals(
        OwnerMapper.map(
                TestUtils.getMockAllowContext(), ownerWithSourceType("DATABASE"), ENTITY_URN)
            .getSource()
            .getType(),
        OwnershipSourceType.DATABASE);
  }

  /** An owner whose stored source has the given type, as a newer version may have written it. */
  private com.linkedin.common.Owner ownerWithSourceType(String sourceType) {
    OwnershipSource source =
        new OwnershipSource()
            .setType(com.linkedin.common.OwnershipSourceType.OTHER)
            .setUrl("https://example.com/owners");
    source.data().put("type", sourceType);
    return pegasusOwnerFor("urn:li:corpuser:jdoe").setSource(source);
  }
}
