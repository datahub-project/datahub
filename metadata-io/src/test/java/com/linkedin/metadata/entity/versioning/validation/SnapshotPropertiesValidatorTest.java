package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SNAPSHOT_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.SnapshotProperties;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpecBuilder;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.extractor.FieldExtractor;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class SnapshotPropertiesValidatorTest {

  private static final String DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_schema.events,PROD)";

  @Test
  public void testUserWriteIsRejected() {
    OperationFingerprint user = mock(OperationFingerprint.class);
    when(user.isSystemAuth()).thenReturn(false);

    assertEquals(SnapshotPropertiesValidator.validateWriters(user, List.of(item("ui"))).count(), 1);
  }

  @Test
  public void testSystemActorOutsideSystemUpdateIsRejected() {
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);

    assertEquals(
        SnapshotPropertiesValidator.validateWriters(system, List.of(item("ui"))).count(), 1);
  }

  @Test
  public void testSnapshotServiceAndSystemUpdateWritesPass() {
    OperationContext exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "writerA");
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);

    assertEquals(
        SnapshotPropertiesValidator.validateWriters(exempt, List.of(item("ui"))).count(), 0);
    assertEquals(
        SnapshotPropertiesValidator.validateWriters(system, List.of(item(SYSTEM_UPDATE_SOURCE)))
            .count(),
        0);
  }

  @Test
  public void testDeleteAndRestateAreRejectedForOrdinaryCaller() {
    OperationFingerprint user = mock(OperationFingerprint.class);
    when(user.isSystemAuth()).thenReturn(false);

    assertEquals(
        validator()
            .validateProposed(
                user,
                List.of(item("ui", ChangeType.DELETE), item("ui", ChangeType.RESTATE)),
                mock(RetrieverContext.class),
                null)
            .count(),
        2);
  }

  @Test
  public void testDeleteAndRestatePassForSnapshotServiceAndSystemUpdate() {
    OperationContext exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "writerA");
    OperationFingerprint system = mock(OperationFingerprint.class);
    when(system.isSystemAuth()).thenReturn(true);

    assertEquals(
        validator()
            .validateProposed(
                exempt,
                List.of(item(null, ChangeType.DELETE), item("ui", ChangeType.RESTATE)),
                mock(RetrieverContext.class),
                null)
            .count(),
        0);
    assertEquals(
        validator()
            .validateProposed(
                system,
                List.of(item(SYSTEM_UPDATE_SOURCE, ChangeType.RESTATE)),
                mock(RetrieverContext.class),
                null)
            .count(),
        0);
  }

  /** An empty aspect has no flags, so it indexes nothing that could hide a live entity. */
  @Test
  @SuppressWarnings("unchecked")
  public void testEmptyAspectIndexesNoLatestFlag() {
    DataSchema schema = new SnapshotProperties().schema();
    AspectSpec spec =
        new EntitySpecBuilder()
            .buildAspectSpec(schema, (Class<RecordTemplate>) (Class<?>) SnapshotProperties.class);

    Map<SearchableFieldSpec, List<Object>> fields =
        FieldExtractor.extractFields(new SnapshotProperties(), spec.getSearchableFieldSpecs());

    assertTrue(fields.values().stream().allMatch(List::isEmpty));
  }

  private static BatchItem item(String source) {
    return item(source, ChangeType.UPSERT);
  }

  /** A null source stands for a delete item, which carries no system metadata. */
  private static BatchItem item(String source, ChangeType changeType) {
    BatchItem item = mock(BatchItem.class);
    when(item.getAspectName()).thenReturn(SNAPSHOT_PROPERTIES_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(changeType);
    when(item.getUrn()).thenReturn(UrnUtils.getUrn(DATASET_URN));
    if (source != null) {
      SystemMetadata sm = new SystemMetadata();
      sm.setProperties(new StringMap(Map.of(APP_SOURCE, source)));
      when(item.getSystemMetadata()).thenReturn(sm);
    }
    return item;
  }

  /** Registered as in {@code SpringStandardPluginConfiguration}. */
  private static SnapshotPropertiesValidator validator() {
    return new SnapshotPropertiesValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(SnapshotPropertiesValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of(
                        "UPSERT",
                        "UPDATE",
                        "PATCH",
                        "CREATE",
                        "CREATE_ENTITY",
                        "DELETE",
                        "RESTATE"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName("*")
                            .aspectName(SNAPSHOT_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }
}
