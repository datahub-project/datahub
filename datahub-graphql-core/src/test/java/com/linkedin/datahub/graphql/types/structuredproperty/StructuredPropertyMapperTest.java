package com.linkedin.datahub.graphql.types.structuredproperty;

import static com.linkedin.metadata.Constants.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringArrayMap;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.PropertyCardinality;
import com.linkedin.datahub.graphql.generated.StructuredPropertyEntity;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PropertyValue;
import com.linkedin.structured.PropertyValueArray;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class StructuredPropertyMapperTest {

  private static final Urn TEST_URN = UrnUtils.getUrn("urn:li:structuredProperty:test");
  private static final Urn TEST_DATA_TYPE_URN = UrnUtils.getUrn("urn:li:dataType:datahub.string");
  private static final Urn TEST_ENTITY_TYPE_URN =
      UrnUtils.getUrn("urn:li:entityType:datahub.dataset");

  @Test
  public void testMapFull() throws Exception {
    EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(TEST_URN);
    EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
    aspectMap.put(
        STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(createFullDefinition().data())));
    aspectMap.put(
        STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(createFullSettings().data())));
    entityResponse.setAspects(aspectMap);

    StructuredPropertyEntity mapped = StructuredPropertyMapper.map(null, entityResponse);

    assertEquals(mapped.getUrn(), TEST_URN.toString());
    assertEquals(mapped.getType(), EntityType.STRUCTURED_PROPERTY);
    assertEquals(mapped.getDefinition().getQualifiedName(), "test");
    assertEquals(mapped.getDefinition().getCardinality(), PropertyCardinality.SINGLE);
    assertEquals(mapped.getDefinition().getImmutable(), (Boolean) true);
    assertEquals(mapped.getDefinition().getValueType().getUrn(), TEST_DATA_TYPE_URN.toString());
    assertEquals(mapped.getDefinition().getDisplayName(), "Test");
    assertEquals(mapped.getDefinition().getDescription(), "Test description");
    assertEquals(mapped.getDefinition().getAllowedValues().size(), 1);
    assertEquals(
        ((com.linkedin.datahub.graphql.generated.StringValue)
                mapped.getDefinition().getAllowedValues().get(0).getValue())
            .getStringValue(),
        "test");
    assertEquals(mapped.getDefinition().getTypeQualifier().getAllowedTypes().size(), 1);
    assertEquals(
        mapped.getDefinition().getTypeQualifier().getAllowedTypes().get(0).getUrn(),
        TEST_ENTITY_TYPE_URN.toString());
    assertEquals(mapped.getSettings().getIsHidden(), (Boolean) true);
  }

  @Test
  public void testMapDefault() {
    EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(TEST_URN);
    entityResponse.setAspects(new EnvelopedAspectMap());

    StructuredPropertyEntity mapped = StructuredPropertyMapper.map(null, entityResponse);

    assertEquals(mapped.getUrn(), TEST_URN.toString());
    assertEquals(mapped.getType(), EntityType.STRUCTURED_PROPERTY);
    assertEquals(mapped.getDefinition().getQualifiedName(), "");
    assertEquals(mapped.getDefinition().getCardinality(), PropertyCardinality.SINGLE);
    assertEquals(mapped.getDefinition().getImmutable(), (Boolean) true);
    assertEquals(mapped.getDefinition().getValueType().getUrn(), "urn:li:dataType:datahub.string");
    assertEquals(mapped.getDefinition().getEntityTypes().size(), 1);
    assertEquals(
        mapped.getDefinition().getEntityTypes().get(0).getUrn(),
        "urn:li:entityType:datahub.dataset");
  }

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testUnknownCardinalityShownAsMultipleWhenTolerated() throws Exception {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    StructuredPropertyEntity mapped =
        StructuredPropertyMapper.map(
            null, responseWithStoredDefinitionField("cardinality", "ORDERED"));

    assertEquals(mapped.getDefinition().getCardinality(), PropertyCardinality.MULTIPLE);
  }

  @Test
  public void testUnknownCardinalityFailsWhenNotTolerated() throws Exception {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    EntityResponse response = responseWithStoredDefinitionField("cardinality", "ORDERED");

    assertThrows(
        IllegalArgumentException.class, () -> StructuredPropertyMapper.map(null, response));
  }

  /** A response whose stored definition holds {@code value}, which only a newer version defines. */
  private EntityResponse responseWithStoredDefinitionField(String field, String value)
      throws Exception {
    com.linkedin.structured.StructuredPropertyDefinition definition = createFullDefinition();
    definition.data().put(field, value);
    EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
    aspectMap.put(
        STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(definition.data())));
    return new EntityResponse().setUrn(TEST_URN).setAspects(aspectMap);
  }

  private com.linkedin.structured.StructuredPropertyDefinition createFullDefinition()
      throws Exception {
    com.linkedin.structured.StructuredPropertyDefinition definition =
        new com.linkedin.structured.StructuredPropertyDefinition();
    definition.setQualifiedName("test");
    definition.setCardinality(com.linkedin.structured.PropertyCardinality.SINGLE);
    definition.setImmutable(true);
    definition.setValueType(TEST_DATA_TYPE_URN);
    definition.setDisplayName("Test");
    definition.setDescription("Test description");
    PropertyValueArray allowedValues = new PropertyValueArray();
    PropertyValue propertyValue = new PropertyValue();
    PrimitivePropertyValue primitivePropertyValue = new PrimitivePropertyValue();
    primitivePropertyValue.setString("test");
    propertyValue.setValue(primitivePropertyValue);
    allowedValues.add(propertyValue);
    definition.setAllowedValues(allowedValues);
    StringArrayMap typeQualifier = new StringArrayMap();
    StringArray allowedTypes = new StringArray();
    allowedTypes.add(TEST_ENTITY_TYPE_URN.toString());
    typeQualifier.put("allowedTypes", allowedTypes);
    definition.setTypeQualifier(typeQualifier);
    definition.setCreated(
        new AuditStamp().setActor(Urn.createFromString("urn:li:corpuser:test")).setTime(0L));
    definition.setLastModified(
        new AuditStamp().setActor(Urn.createFromString("urn:li:corpuser:test")).setTime(0L));
    definition.setEntityTypes(new com.linkedin.common.UrnArray());
    return definition;
  }

  private com.linkedin.structured.StructuredPropertySettings createFullSettings() {
    com.linkedin.structured.StructuredPropertySettings settings =
        new com.linkedin.structured.StructuredPropertySettings();
    settings.setIsHidden(true);
    settings.setShowInSearchFilters(false);
    settings.setShowInAssetSummary(false);
    settings.setHideInAssetSummaryWhenEmpty(false);
    settings.setShowAsAssetBadge(false);
    settings.setShowInColumnsTable(false);
    return settings;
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
  public void testUnknownCardinalityFallbackFollowsTheEnumSwitch(UnknownDataHandling handling)
      throws Exception {
    UnknownDataHandlingsForTests.use(handling);
    EntityResponse response = responseWithStoredDefinitionField("cardinality", "ORDERED");

    if (handling.toleratesUnknownEnum()) {
      assertEquals(
          StructuredPropertyMapper.map(null, response).getDefinition().getCardinality(),
          PropertyCardinality.MULTIPLE);
    } else {
      assertThrows(
          IllegalArgumentException.class, () -> StructuredPropertyMapper.map(null, response));
    }
  }
}
