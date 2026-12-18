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
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.aspect.batch.BatchItem;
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
    SystemMetadata sm = new SystemMetadata();
    sm.setProperties(new StringMap(Map.of(APP_SOURCE, source)));
    BatchItem item = mock(BatchItem.class);
    when(item.getAspectName()).thenReturn(SNAPSHOT_PROPERTIES_ASPECT_NAME);
    when(item.getSystemMetadata()).thenReturn(sm);
    return item;
  }
}
