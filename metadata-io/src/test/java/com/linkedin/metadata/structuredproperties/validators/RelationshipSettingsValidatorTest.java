package com.linkedin.metadata.structuredproperties.validators;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.structuredproperties.validation.RelationshipSettingsValidator;
import com.linkedin.relationshiptype.RelationshipTypeInfo;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.Mockito;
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

  private static final Urn OTHER_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.governance.otherGovernedBy");

  private static StructuredPropertySettings relationshipSettings(Urn relationshipType) {
    return new StructuredPropertySettings()
        .setIsRelationship(true)
        .setRelationshipType(relationshipType);
  }

  private static RetrieverContext retrieverContext(
      SearchRetriever searchRetriever, Map<Urn, StructuredPropertySettings> stored) {
    Map<Urn, List<RecordTemplate>> aspects = new HashMap<>();
    stored.forEach((urn, settings) -> aspects.put(urn, List.of(settings)));
    return storedAspects(searchRetriever, aspects);
  }

  private static RetrieverContext storedAspects(
      SearchRetriever searchRetriever, Map<Urn, List<RecordTemplate>> aspects) {
    return io.datahubproject.metadata.context.RetrieverContext.builder()
        .cachingAspectRetriever(new MockAspectRetriever(aspects))
        .searchRetriever(searchRetriever)
        .graphRetriever(Mockito.mock(GraphRetriever.class))
        .build();
  }

  private static SearchRetriever searchReturning(Urn... urns) {
    SearchEntityArray entities = new SearchEntityArray();
    for (Urn urn : urns) {
      entities.add(new SearchEntity().setEntity(urn));
    }
    SearchRetriever searchRetriever = Mockito.mock(SearchRetriever.class);
    Mockito.when(
            searchRetriever.scroll(
                Mockito.anyList(),
                Mockito.any(Filter.class),
                Mockito.isNull(),
                Mockito.anyInt(),
                Mockito.anyList(),
                Mockito.eq(
                    SearchRetriever
                        .RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED)))
        .thenReturn(new ScrollResult().setEntities(entities));
    return searchRetriever;
  }

  @Test
  public void testClaimingTypeOwnedByAnotherPropertyIsRejected() {
    RetrieverContext context =
        retrieverContext(
            searchReturning(OTHER_PROPERTY_URN),
            Map.of(OTHER_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN)));

    Assert.assertTrue(
        RelationshipSettingsValidator.validateOneRelationshipPerType(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
                context)
            .findAny()
            .isPresent());
  }

  @Test
  public void testStaleSearchHitIsIgnored() {
    Urn elsewhere = UrnUtils.getUrn("urn:li:relationshipType:elsewhere");
    RetrieverContext context =
        retrieverContext(
            searchReturning(OTHER_PROPERTY_URN),
            Map.of(OTHER_PROPERTY_URN, relationshipSettings(elsewhere)));

    Assert.assertTrue(
        RelationshipSettingsValidator.validateOneRelationshipPerType(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
                context)
            .findAny()
            .isEmpty());
  }

  @Test
  public void testUnchangedClaimStaysEditableWhenTypeIsShared() {
    SearchRetriever searchRetriever = searchReturning(OTHER_PROPERTY_URN);
    RetrieverContext context =
        retrieverContext(
            searchRetriever,
            Map.of(OTHER_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN)));

    Assert.assertTrue(
        RelationshipSettingsValidator.validateOneRelationshipPerType(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    relationshipSettings(RELATIONSHIP_TYPE_URN).setIsHidden(true),
                    TEST_REGISTRY),
                context)
            .findAny()
            .isEmpty());
    Mockito.verifyNoInteractions(searchRetriever);
  }

  @Test
  public void testTwoPropertiesClaimingOneTypeInOneBatchAreRejected() {
    Set<ChangeMCP> batch =
        new HashSet<>(
            TestMCP.ofOneMCP(
                TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY));
    batch.addAll(
        TestMCP.ofOneMCP(
            OTHER_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY));

    Assert.assertEquals(
        RelationshipSettingsValidator.validateOneRelationshipPerType(
                OperationFingerprint.EMPTY, batch, retrieverContext(searchReturning(), Map.of()))
            .count(),
        2);
  }

  private static RelationshipSettingsValidator patchValidator() {
    return new RelationshipSettingsValidator()
        .setGraphEdgesEnabled(true)
        .setConfig(
            AspectPluginConfig.builder()
                .className(RelationshipSettingsValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of("UPSERT", "PATCH"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName(Constants.STRUCTURED_PROPERTY_ENTITY_NAME)
                            .aspectName(Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME)
                            .build()))
                .build());
  }

  @Test
  public void testPatchNotCheckedAtRequestStage() {
    for (boolean alternateValidation : new boolean[] {true, false}) {
      Assert.assertEquals(
          patchValidator()
              .validateProposed(
                  OperationFingerprint.EMPTY,
                  Set.of(HidePropertyValidatorTest.invalidSettingsPatch(alternateValidation)),
                  retrieverContext(searchReturning(), Map.of()),
                  null)
              .count(),
          0);
    }
  }

  @Test
  public void testAppliedPatchSettingRelationshipWithoutPointerIsRejected() {
    Assert.assertTrue(
        patchValidator()
            .validatePreCommit(
                OperationFingerprint.EMPTY,
                List.<ChangeMCP>of(
                    HidePropertyValidatorTest.appliedPatch(
                        new StructuredPropertySettings(),
                        new StructuredPropertySettings().setIsRelationship(true))),
                retrieverContext(searchReturning(), Map.of()))
            .anyMatch(
                e ->
                    e.getMessage()
                        .contains(RelationshipSettingsValidator.MISSING_POINTER_MESSAGE)));
  }

  @Test
  public void testTurningRelationshipOnIsRejected() {
    Assert.assertEquals(
        RelationshipSettingsValidator.validateImmutableRelationship(
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    new StructuredPropertySettings().setRelationshipType(RELATIONSHIP_TYPE_URN),
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    TEST_REGISTRY))
            .count(),
        1);
  }

  @Test
  public void testTurningRelationshipOffIsRejected() {
    Assert.assertEquals(
        RelationshipSettingsValidator.validateImmutableRelationship(
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    new StructuredPropertySettings().setRelationshipType(RELATIONSHIP_TYPE_URN),
                    TEST_REGISTRY))
            .count(),
        1);
  }

  @Test
  public void testRepointingARelationshipIsRejected() {
    List<String> messages =
        RelationshipSettingsValidator.validateImmutableRelationship(
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    relationshipSettings(UrnUtils.getUrn("urn:li:relationshipType:ownedBy")),
                    TEST_REGISTRY))
            .map(AspectValidationException::getMessage)
            .toList();
    Assert.assertEquals(messages.size(), 1);
    Assert.assertTrue(
        messages
            .get(0)
            .contains(RelationshipSettingsValidator.IMMUTABLE_RELATIONSHIP_TYPE_MESSAGE));
  }

  @Test
  public void testClearingARelationshipsPointerIsRejected() {
    Assert.assertTrue(
        RelationshipSettingsValidator.validateImmutableRelationship(
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    new StructuredPropertySettings().setIsRelationship(true),
                    TEST_REGISTRY))
            .anyMatch(
                e ->
                    e.getMessage()
                        .contains(
                            RelationshipSettingsValidator.IMMUTABLE_RELATIONSHIP_TYPE_MESSAGE)));
  }

  @Test
  public void testFirstSettingsMayDeclareARelationship() {
    Assert.assertTrue(
        RelationshipSettingsValidator.validateImmutableRelationship(
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    null,
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  @Test
  public void testEditingOtherSettingsOfARelationshipIsAllowed() {
    Assert.assertTrue(
        RelationshipSettingsValidator.validateImmutableRelationship(
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    relationshipSettings(RELATIONSHIP_TYPE_URN).setShowInSearchFilters(true),
                    TEST_REGISTRY))
            .findAny()
            .isEmpty());
  }

  private static final StructuredPropertyDefinition URN_DEFINITION =
      new StructuredPropertyDefinition()
          .setQualifiedName("io.acryl.governance.governedBy")
          .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.urn"))
          .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")));

  /**
   * A search for entities with a value for the property, finding {@code urns}. It only answers when
   * soft-deleted entities are included, so a value on a soft-deleted entity counts.
   */
  private static SearchRetriever valuesSearchReturning(Urn... urns) {
    SearchEntityArray entities = new SearchEntityArray();
    for (Urn urn : urns) {
      entities.add(new SearchEntity().setEntity(urn));
    }
    SearchRetriever searchRetriever = Mockito.mock(SearchRetriever.class);
    Mockito.when(
            searchRetriever.scroll(
                Mockito.anyList(),
                Mockito.any(Filter.class),
                Mockito.isNull(),
                Mockito.eq(1),
                Mockito.anyList(),
                Mockito.eq(
                    SearchRetriever
                        .RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED)))
        .thenReturn(new ScrollResult().setEntities(entities));
    return searchRetriever;
  }

  @Test
  public void testFirstRelationshipSettingsAreRejectedWhenThePropertyHasValues() {
    RetrieverContext context =
        storedAspects(
            valuesSearchReturning(NON_RELATIONSHIP_TYPE_URN),
            Map.of(TEST_PROPERTY_URN, List.of(URN_DEFINITION)));

    Assert.assertTrue(
        RelationshipSettingsValidator.validateNotYetAssigned(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
                context)
            .anyMatch(
                e ->
                    e.getMessage()
                        .contains(RelationshipSettingsValidator.ALREADY_ASSIGNED_MESSAGE)));
  }

  @Test
  public void testFirstRelationshipSettingsAreAllowedWhenThePropertyHasNoValues() {
    RetrieverContext context =
        storedAspects(valuesSearchReturning(), Map.of(TEST_PROPERTY_URN, List.of(URN_DEFINITION)));

    Assert.assertTrue(
        RelationshipSettingsValidator.validateNotYetAssigned(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
                context)
            .findAny()
            .isEmpty());
  }

  @Test
  public void testValuesAreNotSearchedWithoutAStoredDefinition() {
    SearchRetriever searchRetriever = valuesSearchReturning(NON_RELATIONSHIP_TYPE_URN);

    Assert.assertTrue(
        RelationshipSettingsValidator.validateNotYetAssigned(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
                storedAspects(searchRetriever, Map.of()))
            .findAny()
            .isEmpty());
    Mockito.verifyNoInteractions(searchRetriever);
  }

  @Test
  public void testValuesAreNotSearchedWhenSettingsAlreadyExist() {
    SearchRetriever searchRetriever = valuesSearchReturning(NON_RELATIONSHIP_TYPE_URN);

    Assert.assertTrue(
        RelationshipSettingsValidator.validateNotYetAssigned(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    TEST_PROPERTY_URN,
                    relationshipSettings(RELATIONSHIP_TYPE_URN),
                    relationshipSettings(RELATIONSHIP_TYPE_URN).setIsHidden(true),
                    TEST_REGISTRY),
                storedAspects(searchRetriever, Map.of(TEST_PROPERTY_URN, List.of(URN_DEFINITION))))
            .findAny()
            .isEmpty());
    Mockito.verifyNoInteractions(searchRetriever);
  }

  private static long missingTypeExceptions(
      Set<ChangeMCP> batch, Map<Urn, List<RecordTemplate>> stored) {
    Set<ChangeMCP> settingsChanges =
        batch.stream()
            .filter(
                i -> Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME.equals(i.getAspectName()))
            .collect(Collectors.toSet());
    return RelationshipSettingsValidator.validateRelationshipTypeExists(
            OperationFingerprint.EMPTY,
            settingsChanges,
            batch,
            storedAspects(searchReturning(), stored))
        .count();
  }

  @Test
  public void testPointingAtAMissingRelationshipTypeIsRejected() {
    Assert.assertEquals(
        missingTypeExceptions(
            TestMCP.ofOneMCP(
                TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
            Map.of()),
        1);
  }

  @Test
  public void testPointingAtASoftDeletedRelationshipTypeIsRejected() {
    Assert.assertEquals(
        missingTypeExceptions(
            TestMCP.ofOneMCP(
                TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
            Map.of(
                RELATIONSHIP_TYPE_URN,
                List.of(
                    new RelationshipTypeInfo().setDisplayName("Governed By"),
                    new Status().setRemoved(true)))),
        1);
  }

  @Test
  public void testPointingAtALiveRelationshipTypeIsAllowed() {
    Assert.assertEquals(
        missingTypeExceptions(
            TestMCP.ofOneMCP(
                TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY),
            Map.of(
                RELATIONSHIP_TYPE_URN,
                List.of(new RelationshipTypeInfo().setDisplayName("Governed By")))),
        0);
  }

  @Test
  public void testPointingAtARelationshipTypeCreatedInTheSameBatchIsAllowed() {
    Set<ChangeMCP> batch =
        new HashSet<>(
            TestMCP.ofOneMCP(
                TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY));
    batch.addAll(
        TestMCP.ofOneMCP(
            RELATIONSHIP_TYPE_URN,
            new RelationshipTypeInfo().setDisplayName("Governed By"),
            TEST_REGISTRY));

    Assert.assertEquals(missingTypeExceptions(batch, Map.of()), 0);
  }

  @Test
  public void testPointingAtASoftDeletedRelationshipTypeWrittenInTheSameBatchIsRejected() {
    Set<ChangeMCP> batch =
        new HashSet<>(
            TestMCP.ofOneMCP(
                TEST_PROPERTY_URN, relationshipSettings(RELATIONSHIP_TYPE_URN), TEST_REGISTRY));
    batch.addAll(
        TestMCP.ofOneMCP(
            RELATIONSHIP_TYPE_URN,
            new RelationshipTypeInfo().setDisplayName("Governed By"),
            TEST_REGISTRY));

    Assert.assertEquals(
        missingTypeExceptions(
            batch,
            Map.of(
                RELATIONSHIP_TYPE_URN,
                List.of(
                    new RelationshipTypeInfo().setDisplayName("Governed By"),
                    new Status().setRemoved(true)))),
        1);
  }
}
