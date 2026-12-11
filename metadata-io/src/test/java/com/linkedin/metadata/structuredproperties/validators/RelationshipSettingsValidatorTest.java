package com.linkedin.metadata.structuredproperties.validators;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.structuredproperties.validation.RelationshipSettingsValidator;
import com.linkedin.relationshiptype.RelationshipTypeInfo;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import org.testng.Assert;
import org.testng.annotations.Test;

public class RelationshipSettingsValidatorTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();

  private static final Urn TEST_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.governance.governedBy");
  private static final Urn RELATIONSHIP_TYPE_URN =
      UrnUtils.getUrn("urn:li:relationshipType:governedBy");
  private static final Urn NON_RELATIONSHIP_TYPE_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)");

  @Test
  public void testRelationshipWithPointerIsValid() {
    StructuredPropertySettings settings =
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(RELATIONSHIP_TYPE_URN);

    Assert.assertTrue(
        RelationshipSettingsValidator.validateSettingsUpserts(
                TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, settings, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testNonRelationshipWithoutPointerIsValid() {
    StructuredPropertySettings settings = new StructuredPropertySettings().setIsHidden(true);

    Assert.assertTrue(
        RelationshipSettingsValidator.validateSettingsUpserts(
                TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, settings, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testRelationshipWithoutPointerIsRejected() {
    StructuredPropertySettings settings = new StructuredPropertySettings().setIsRelationship(true);

    Assert.assertFalse(
        RelationshipSettingsValidator.validateSettingsUpserts(
                TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, settings, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testPointerMustBeRelationshipTypeUrn() {
    StructuredPropertySettings settings =
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(NON_RELATIONSHIP_TYPE_URN);

    Assert.assertFalse(
        RelationshipSettingsValidator.validateSettingsUpserts(
                TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, settings, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testTurningRelationshipOnIsRejectedWhenGraphEdgesDisabled() {
    StructuredPropertySettings previous = new StructuredPropertySettings();
    StructuredPropertySettings settings =
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(RELATIONSHIP_TYPE_URN);

    Assert.assertFalse(
        RelationshipSettingsValidator.validateRelationshipsDisabled(
                TestMCP.ofOneMCP(TEST_PROPERTY_URN, previous, settings, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testEditingAnExistingRelationshipIsAllowedWhenGraphEdgesDisabled() {
    StructuredPropertySettings previous =
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(RELATIONSHIP_TYPE_URN);
    StructuredPropertySettings settings =
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(RELATIONSHIP_TYPE_URN)
            .setShowInSearchFilters(true);

    Assert.assertTrue(
        RelationshipSettingsValidator.validateRelationshipsDisabled(
                TestMCP.ofOneMCP(TEST_PROPERTY_URN, previous, settings, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testCreatingARelationshipTypeIsRejectedWhenGraphEdgesDisabled() {
    RelationshipTypeInfo info = new RelationshipTypeInfo().setDisplayName("Governed By");

    Assert.assertFalse(
        RelationshipSettingsValidator.validateRelationshipsDisabled(
                TestMCP.ofOneMCP(RELATIONSHIP_TYPE_URN, info, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testEditingAnExistingRelationshipTypeIsAllowedWhenGraphEdgesDisabled() {
    RelationshipTypeInfo previous = new RelationshipTypeInfo().setDisplayName("Governed By");
    RelationshipTypeInfo info = new RelationshipTypeInfo().setDisplayName("Owned By");

    Assert.assertTrue(
        RelationshipSettingsValidator.validateRelationshipsDisabled(
                TestMCP.ofOneMCP(RELATIONSHIP_TYPE_URN, previous, info, TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }
}
