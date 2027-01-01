package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.IS_SNAPSHOT_FIELD_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_KEY_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ValidationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SnapshotHeldPropertyDeleteValidatorTest {

  private static final Urn PROPERTY_URN = UrnUtils.getUrn("urn:li:structuredProperty:my.prop");
  private static final Urn SNAPSHOT_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_schema.events__v1,PROD)");

  private static final Urn COLUMN_COPY_URN =
      UrnUtils.getUrn("urn:li:schemaField:(" + SNAPSHOT_URN + ",col_a)");

  private SnapshotHeldPropertyDeleteValidator validator;
  private SearchRetriever searchRetriever;
  private AspectRetriever aspectRetriever;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setUp() {
    validator =
        new SnapshotHeldPropertyDeleteValidator()
            .setConfig(
                AspectPluginConfig.builder()
                    .className("test")
                    .enabled(true)
                    .supportedOperations(List.of("DELETE"))
                    .supportedEntityAspectNames(
                        List.of(
                            propertyAspect(STRUCTURED_PROPERTY_KEY_ASPECT_NAME),
                            propertyAspect(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)))
                    .build());
    searchRetriever = mock(SearchRetriever.class);
    aspectRetriever = mock(AspectRetriever.class);
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getSearchRetriever()).thenReturn(searchRetriever);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    when(aspectRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    mockDefinitionFor(UrnUtils.getUrn("urn:li:entityType:datahub.dataset"));
  }

  @Test
  public void refusesHardDeleteWhileSnapshotHoldsValue() {
    mockSnapshotHolders(SNAPSHOT_URN);

    assertEquals(validate(STRUCTURED_PROPERTY_KEY_ASPECT_NAME).size(), 1);
    assertEquals(validate(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME).size(), 1);
  }

  @Test
  public void searchesSnapshotsOnlyAndEveryVersionOfTheDefinition() {
    mockSnapshotHolders();

    validate(STRUCTURED_PROPERTY_KEY_ASPECT_NAME);

    ArgumentCaptor<Filter> filter = ArgumentCaptor.forClass(Filter.class);
    verify(searchRetriever)
        .scroll(
            eq(List.of("dataset")),
            filter.capture(),
            isNull(),
            eq(1),
            anyList(),
            argThat(flags -> flags.isFilterOnIndexFieldNames() && flags.isIncludeSoftDeleted()));
    List<String> searchedFields = new ArrayList<>();
    for (ConjunctiveCriterion branch : filter.getValue().getOr()) {
      searchedFields.add(branch.getAnd().get(0).getField());
      assertTrue(
          branch.getAnd().stream()
              .anyMatch(c -> IS_SNAPSHOT_FIELD_NAME.equals(c.getField()) && !c.isNegated()));
    }
    assertEquals(
        searchedFields,
        List.of("structuredProperties.my_prop", "structuredProperties._versioned.my_prop"));
  }

  @Test
  public void refusesHardDeleteWhileAColumnCopyHoldsValue() {
    mockDefinitionFor(
        UrnUtils.getUrn("urn:li:entityType:datahub.dataset"),
        UrnUtils.getUrn("urn:li:entityType:datahub.schemaField"));
    // Entity types come from the definition lowercased, as the reference cleanup searches them.
    when(searchRetriever.scroll(
            eq(List.of("dataset", "schemafield")), any(), any(), anyInt(), anyList(), any()))
        .thenReturn(
            new ScrollResult()
                .setEntities(new SearchEntityArray(new SearchEntity().setEntity(COLUMN_COPY_URN))));

    assertEquals(validate(STRUCTURED_PROPERTY_KEY_ASPECT_NAME).size(), 1);
  }

  /** An update can empty the list while snapshots still hold values, so every type is searched. */
  @Test
  public void refusesHardDeleteWhenTheDefinitionListsNoEntityTypes() {
    mockDefinitionFor();
    when(searchRetriever.scroll(eq(List.of()), any(), any(), anyInt(), anyList(), any()))
        .thenReturn(
            new ScrollResult()
                .setEntities(new SearchEntityArray(new SearchEntity().setEntity(SNAPSHOT_URN))));

    assertEquals(validate(STRUCTURED_PROPERTY_KEY_ASPECT_NAME).size(), 1);
  }

  @Test
  public void allowsHardDeleteWhenNoSnapshotHoldsValue() {
    mockSnapshotHolders();

    assertTrue(validate(STRUCTURED_PROPERTY_KEY_ASPECT_NAME).isEmpty());
  }

  @Test
  public void allowsSoftDelete() {
    mockSnapshotHolders(SNAPSHOT_URN);

    assertTrue(validate(STATUS_ASPECT_NAME).isEmpty());
  }

  @Test
  public void doesNotStopARollback() {
    mockSnapshotHolders(SNAPSHOT_URN);
    OperationContext rollback =
        TestOperationContexts.systemContextNoSearchAuthorization().toBuilder()
            .validationContext(ValidationContext.builder().isRollbackDeletion(true).build())
            .build(TestOperationContexts.TEST_SYSTEM_AUTH, true);

    assertTrue(validate(rollback, STRUCTURED_PROPERTY_KEY_ASPECT_NAME).isEmpty());
  }

  private static AspectPluginConfig.EntityAspectName propertyAspect(String aspectName) {
    return AspectPluginConfig.EntityAspectName.builder()
        .entityName(STRUCTURED_PROPERTY_ENTITY_NAME)
        .aspectName(aspectName)
        .build();
  }

  private List<AspectValidationException> validate(String aspectName) {
    return validate(OperationFingerprint.EMPTY, aspectName);
  }

  private List<AspectValidationException> validate(
      OperationFingerprint context, String aspectName) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(PROPERTY_URN);
    final boolean isSoftDelete = STATUS_ASPECT_NAME.equals(aspectName);
    when(item.getChangeType()).thenReturn(isSoftDelete ? ChangeType.UPSERT : ChangeType.DELETE);
    when(item.getAspectName()).thenReturn(aspectName);
    return validator.validateProposed(context, List.of(item), retrieverContext, null).toList();
  }

  private void mockDefinitionFor(Urn... entityTypes) {
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setQualifiedName("my.prop")
            .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))
            .setEntityTypes(new UrnArray(Arrays.asList(entityTypes)));
    when(aspectRetriever.getLatestAspectObject(
            any(), eq(PROPERTY_URN), eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)))
        .thenReturn(new Aspect(definition.data()));
  }

  private void mockSnapshotHolders(Urn... holders) {
    SearchEntityArray entities = new SearchEntityArray();
    for (Urn holder : holders) {
      entities.add(new SearchEntity().setEntity(holder));
    }
    when(searchRetriever.scroll(any(), any(), any(), anyInt(), anyList(), any()))
        .thenReturn(new ScrollResult().setEntities(entities));
  }
}
