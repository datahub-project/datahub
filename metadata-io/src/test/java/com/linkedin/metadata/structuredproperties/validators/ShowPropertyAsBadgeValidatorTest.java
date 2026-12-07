package com.linkedin.metadata.structuredproperties.validators;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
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
import com.linkedin.metadata.structuredproperties.validation.ShowPropertyAsBadgeValidator;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import org.mockito.Mockito;
import org.testcontainers.shaded.com.google.common.collect.ImmutableMap;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ShowPropertyAsBadgeValidatorTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();
  private static final Urn TEST_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.privacy.retentionTime");
  private static final Urn EXISTING_BADGE_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.privacy.existingBadge");

  private SearchRetriever mockSearchRetriever;
  private MockAspectRetriever mockAspectRetriever;
  private GraphRetriever mockGraphRetriever;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setup() {
    mockSearchRetriever = Mockito.mock(SearchRetriever.class);

    StructuredPropertySettings propertySettings =
        new StructuredPropertySettings()
            .setShowAsAssetBadge(true)
            .setShowInAssetSummary(true)
            .setShowInSearchFilters(true);
    mockAspectRetriever =
        new MockAspectRetriever(
            ImmutableMap.of(
                TEST_PROPERTY_URN,
                Collections.singletonList(propertySettings),
                EXISTING_BADGE_URN,
                Collections.singletonList(propertySettings)));
    mockGraphRetriever = Mockito.mock(GraphRetriever.class);
    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .cachingAspectRetriever(mockAspectRetriever)
            .searchRetriever(mockSearchRetriever)
            .graphRetriever(mockGraphRetriever)
            .build();
  }

  @Test
  public void testValidUpsert() {

    // Create settings with showAsAssetBadge = true
    StructuredPropertySettings propertySettings =
        new StructuredPropertySettings()
            .setShowAsAssetBadge(true)
            .setShowInAssetSummary(true)
            .setShowInSearchFilters(true);

    Mockito.when(
            mockSearchRetriever.scroll(
                Mockito.eq(Collections.singletonList(STRUCTURED_PROPERTY_ENTITY_NAME)),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(10)))
        .thenReturn(new ScrollResult().setEntities(new SearchEntityArray()));

    // Test validation
    Stream<AspectValidationException> validationResult =
        ShowPropertyAsBadgeValidator.validateSettingsUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, propertySettings, TEST_REGISTRY),
            retrieverContext);

    // Assert no validation exceptions
    Assert.assertTrue(validationResult.findAny().isEmpty());
  }

  @Test
  public void testInvalidUpsertWithExistingBadge() {

    // Create settings with showAsAssetBadge = true
    StructuredPropertySettings propertySettings =
        new StructuredPropertySettings()
            .setShowAsAssetBadge(true)
            .setShowInAssetSummary(true)
            .setShowInSearchFilters(true);

    // Mock search results with an existing badge
    SearchEntity existingBadge = new SearchEntity();
    existingBadge.setEntity(EXISTING_BADGE_URN);
    ScrollResult mockResult = new ScrollResult();
    mockResult.setEntities(new SearchEntityArray(Collections.singletonList(existingBadge)));
    Mockito.when(
            mockSearchRetriever.scroll(
                Mockito.eq(Collections.singletonList(STRUCTURED_PROPERTY_ENTITY_NAME)),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(10)))
        .thenReturn(mockResult);

    // Test validation
    Stream<AspectValidationException> validationResult =
        ShowPropertyAsBadgeValidator.validateSettingsUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, propertySettings, TEST_REGISTRY),
            retrieverContext);

    // Assert validation exception exists
    Assert.assertFalse(validationResult.findAny().isEmpty());
  }

  @Test
  public void testValidUpsertWithShowAsAssetBadgeFalse() {

    // Create settings with showAsAssetBadge = false
    StructuredPropertySettings propertySettings =
        new StructuredPropertySettings()
            .setShowAsAssetBadge(false)
            .setShowInAssetSummary(true)
            .setShowInSearchFilters(true);

    // Mock search results with an existing badge (shouldn't matter since we're setting false)
    SearchEntity existingBadge = new SearchEntity();
    existingBadge.setEntity(EXISTING_BADGE_URN);
    ScrollResult mockResult = new ScrollResult();
    mockResult.setEntities(new SearchEntityArray(Collections.singletonList(existingBadge)));
    Mockito.when(
            mockSearchRetriever.scroll(
                Mockito.eq(Collections.singletonList(STRUCTURED_PROPERTY_ENTITY_NAME)),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(10)))
        .thenReturn(mockResult);

    // Test validation
    Stream<AspectValidationException> validationResult =
        ShowPropertyAsBadgeValidator.validateSettingsUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, propertySettings, TEST_REGISTRY),
            retrieverContext);

    // Assert no validation exceptions
    Assert.assertTrue(validationResult.findAny().isEmpty());
  }

  @Test
  public void testValidUpsertWhenUpdatingSamePropertyWithBadge() {
    // Updating a property that already has showAsAssetBadge = true should succeed
    // This is the bug fix scenario from CUS-6349

    StructuredPropertySettings propertySettings =
        new StructuredPropertySettings()
            .setShowAsAssetBadge(true)
            .setShowInAssetSummary(true)
            .setShowInSearchFilters(true);

    // Mock search returns the SAME property being updated (it already has badge)
    SearchEntity sameProperty = new SearchEntity();
    sameProperty.setEntity(TEST_PROPERTY_URN);
    ScrollResult mockResult = new ScrollResult();
    mockResult.setEntities(new SearchEntityArray(Collections.singletonList(sameProperty)));
    Mockito.when(
            mockSearchRetriever.scroll(
                Mockito.eq(Collections.singletonList(STRUCTURED_PROPERTY_ENTITY_NAME)),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(10)))
        .thenReturn(mockResult);

    // Test validation - should pass because we're updating the same property
    Stream<AspectValidationException> validationResult =
        ShowPropertyAsBadgeValidator.validateSettingsUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_PROPERTY_URN, propertySettings, TEST_REGISTRY),
            retrieverContext);

    // Assert no validation exceptions
    Assert.assertTrue(validationResult.findAny().isEmpty());
  }

  private static final ShowPropertyAsBadgeValidator VALIDATOR =
      new ShowPropertyAsBadgeValidator()
          .setConfig(
              AspectPluginConfig.builder()
                  .className(ShowPropertyAsBadgeValidator.class.getName())
                  .enabled(true)
                  .supportedOperations(
                      List.of("UPSERT", "UPDATE", "CREATE", "CREATE_ENTITY", "RESTATE", "PATCH"))
                  .supportedEntityAspectNames(
                      List.of(
                          AspectPluginConfig.EntityAspectName.builder()
                              .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
                              .aspectName(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME)
                              .build()))
                  .build());

  /** A PATCH has no merged aspect at the request stage, so it is checked at pre-commit. */
  @Test
  public void testPatchNotCheckedAtRequestStage() {
    mockExistingBadge();
    for (boolean alternateValidation : new boolean[] {true, false}) {
      Assert.assertEquals(
          VALIDATOR
              .validateProposed(
                  OperationFingerprint.EMPTY,
                  Set.of(HidePropertyValidatorTest.invalidSettingsPatch(alternateValidation)),
                  retrieverContext,
                  null)
              .count(),
          0);
    }
  }

  @Test
  public void testAppliedPatchAddingSecondBadgeRejected() {
    mockExistingBadge();
    Assert.assertEquals(
        preCommitCount(
            HidePropertyValidatorTest.appliedPatch(
                new StructuredPropertySettings(),
                new StructuredPropertySettings().setShowAsAssetBadge(true))),
        1);
  }

  /** A PATCH that turns the badge on with no competing badge passes pre-commit. */
  @Test
  public void testAppliedPatchAddingFirstBadgeAllowed() {
    Mockito.when(
            mockSearchRetriever.scroll(
                Mockito.eq(Collections.singletonList(STRUCTURED_PROPERTY_ENTITY_NAME)),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(10)))
        .thenReturn(new ScrollResult().setEntities(new SearchEntityArray()));
    Assert.assertEquals(
        preCommitCount(
            HidePropertyValidatorTest.appliedPatch(
                new StructuredPropertySettings(),
                new StructuredPropertySettings().setShowAsAssetBadge(true))),
        0);
  }

  /** A property that already showed its badge must not be blocked by an unrelated patch. */
  @Test
  public void testAppliedPatchKeepingBadgeAllowed() throws CloneNotSupportedException {
    mockExistingBadge();
    StructuredPropertySettings badge = new StructuredPropertySettings().setShowAsAssetBadge(true);
    Assert.assertEquals(
        preCommitCount(
            HidePropertyValidatorTest.appliedPatch(
                badge, badge.copy().setShowInAssetSummary(true))),
        0);
  }

  private long preCommitCount(TestMCP item) {
    return VALIDATOR
        .validatePreCommit(OperationFingerprint.EMPTY, List.<ChangeMCP>of(item), retrieverContext)
        .count();
  }

  private void mockExistingBadge() {
    SearchEntity existingBadge = new SearchEntity();
    existingBadge.setEntity(EXISTING_BADGE_URN);
    Mockito.when(
            mockSearchRetriever.scroll(
                Mockito.eq(Collections.singletonList(STRUCTURED_PROPERTY_ENTITY_NAME)),
                Mockito.any(Filter.class),
                Mockito.eq(null),
                Mockito.eq(10)))
        .thenReturn(
            new ScrollResult()
                .setEntities(new SearchEntityArray(Collections.singletonList(existingBadge))));
  }
}
