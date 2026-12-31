package com.linkedin.datahub.graphql.types.entitytype;

import static com.linkedin.metadata.Constants.ENTITY_TYPE_INFO_ASPECT_NAME;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.EntityTypeEntity;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entitytype.EntityTypeInfo;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import java.util.Map;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class EntityTypeEntityMapperTest {

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testKnownEntityTypeMapsToItsType() {
    EntityTypeEntity result =
        EntityTypeEntityMapper.map(null, entityTypeResponse("urn:li:entityType:datahub.dataset"));

    assertEquals(result.getInfo().getType(), EntityType.DATASET);
  }

  @Test
  public void testEntityTypeUnknownToThisBuildMapsToOther() {
    // After a version rollback, the newer build's bootstrap has already written entityType
    // entities for types this build does not know. Mapping them must not fail the batch.
    EntityTypeEntity result =
        EntityTypeEntityMapper.map(
            null, entityTypeResponse("urn:li:entityType:datahub.entityFromNewerBuild"));

    assertEquals(result.getUrn(), "urn:li:entityType:datahub.entityFromNewerBuild");
    assertEquals(result.getInfo().getQualifiedName(), "datahub.entityFromNewerBuild");
    assertEquals(result.getInfo().getType(), EntityType.OTHER);
  }

  @Test
  public void testMissingInfoGetsFallbackWhenTolerated() {
    // An entity type a newer version added has no entity type entity in this version.
    EntityTypeEntity mapped = EntityTypeEntityMapper.map(null, noTypeEntityResponse());

    assertEquals(mapped.getInfo().getType(), EntityType.OTHER);
    assertEquals(mapped.getInfo().getQualifiedName(), "datahub.mlAgentFromN");
    assertEquals(mapped.getInfo().getDisplayName(), "datahub.mlAgentFromN");
  }

  @Test
  public void testMissingInfoStaysNullWhenNotTolerated() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    EntityTypeEntity mapped = EntityTypeEntityMapper.map(null, noTypeEntityResponse());

    assertNull(mapped.getInfo());
  }

  private static EntityResponse noTypeEntityResponse() {
    return new EntityResponse()
        .setUrn(UrnUtils.getUrn("urn:li:entityType:datahub.mlAgentFromN"))
        .setEntityName("entityType")
        .setAspects(new EnvelopedAspectMap());
  }

  private static EntityResponse entityTypeResponse(String urn) {
    EntityTypeInfo info =
        new EntityTypeInfo().setQualifiedName(urn.substring("urn:li:entityType:".length()));
    EnvelopedAspect aspect = new EnvelopedAspect().setValue(new Aspect(info.data()));
    return new EntityResponse()
        .setUrn(UrnUtils.getUrn(urn))
        .setEntityName("entityType")
        .setAspects(new EnvelopedAspectMap(Map.of(ENTITY_TYPE_INFO_ASPECT_NAME, aspect)));
  }

  /** Each kind of tolerance on its own, to check a fallback follows its own switch only. */
  @DataProvider(name = "singleSwitchHandlings")
  public static Object[][] singleSwitchHandlings() {
    return new Object[][] {
      {TolerantHandling.of(true, false, entityType -> true)},
      {TolerantHandling.of(false, true, entityType -> true)},
    };
  }

  @Test(dataProvider = "singleSwitchHandlings")
  public void testMissingInfoFallbackFollowsTheEntityAspectSwitch(UnknownDataHandling handling) {
    UnknownDataHandlingsForTests.use(handling);

    EntityTypeEntity mapped = EntityTypeEntityMapper.map(null, noTypeEntityResponse());

    if (handling.toleratesUnknownEntityAspect()) {
      assertEquals(mapped.getInfo().getType(), EntityType.OTHER);
    } else {
      assertNull(mapped.getInfo());
    }
  }
}
