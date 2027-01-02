package com.linkedin.metadata.entity.ebean.batch;

import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.CHART_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ASPECT;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ASPECT_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.chart.ChartInfo;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.ChangeAuditStamps;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.key.SchemaFieldKey;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.testng.Assert.ThrowingRunnable;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Writes that name an entity type or aspect the registry retired are rejected when their item is
 * built, whatever unknown-data tolerance says, and a DELETE of one is a no-op.
 */
public class RetiredNameWriteTest {

  private static final AuditStamp AUDIT_STAMP = AuditStampUtils.createDefaultAuditStamp();

  private EntityRegistry registry;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setup() {
    registry = spy(TestOperationContexts.systemContextNoSearchAuthorization().getEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    CachingAspectRetriever aspectRetriever = mock(CachingAspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .cachingAspectRetriever(aspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testEveryBuilderRejectsRetiredEntityType(UnknownDataHandlingModes.Mode mode) {
    mode.use();

    builders(RETIRED_ENTITY_URN, STATUS_ASPECT_NAME, new Status().setRemoved(false), statusPatch())
        .forEach(
            (builder, build) -> assertRejectedAsRetired(builder, build, RETIRED_ENTITY_TYPE, null));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testEveryBuilderRejectsRetiredAspect(UnknownDataHandlingModes.Mode mode) {
    mode.use();

    builders(DATASET_URN, RETIRED_ASPECT, chartInfo(), chartInfoPatch())
        .forEach(
            (builder, build) ->
                assertRejectedAsRetired(
                    builder, build, RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testKeyOnlyProposalNestingARetiredTypeIsRejectedAsRetired(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();

    Map<String, ThrowingRunnable> builders = new LinkedHashMap<>();
    builders.put(
        "ChangeItemImpl from a proposal",
        () ->
            ChangeItemImpl.builder()
                .build(
                    keyOnlySchemaFieldOfRetiredParent(),
                    AUDIT_STAMP,
                    retrieverContext.getAspectRetriever()));
    builders.put(
        "ProposedItem",
        () ->
            ProposedItem.builder()
                .build(keyOnlySchemaFieldOfRetiredParent(), AUDIT_STAMP, registry));
    builders.forEach(
        (builder, build) -> assertRejectedAsRetired(builder, build, RETIRED_ENTITY_TYPE, null));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testStillRegisteredNamesKeepWorking(UnknownDataHandlingModes.Mode mode) {
    mode.use();

    // The aspect retired from datasets is still registered on charts.
    builders(CHART_URN, RETIRED_ASPECT, chartInfo(), chartInfoPatch())
        .forEach((builder, build) -> assertBuilds(builder, build));
    // Datasets lost one aspect, not the others.
    builders(DATASET_URN, STATUS_ASPECT_NAME, new Status().setRemoved(false), statusPatch())
        .forEach((builder, build) -> assertBuilds(builder, build));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testApiBatchFailsOnRetiredWrite(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    List<MetadataChangeProposal> mcps =
        List.of(
            upsert(CHART_URN, RETIRED_ASPECT, chartInfo()),
            upsert(DATASET_URN, RETIRED_ASPECT, chartInfo()));

    // Batch building skips a proposal that fails with an IllegalArgumentException. A retired write
    // must reach the API caller instead.
    RetiredNameException e =
        expectThrows(
            RetiredNameException.class,
            () -> AspectsBatchImpl.builder().mcps(mcps, AUDIT_STAMP, retrieverContext));
    assertTrue(e.getMessage().contains("retired"), e.getMessage());
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testQueueBatchRecordsRetiredWriteAsRejected(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    MetadataChangeProposal registered = upsert(CHART_URN, RETIRED_ASPECT, chartInfo());
    MetadataChangeProposal retired = upsert(DATASET_URN, RETIRED_ASPECT, chartInfo());

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(
                List.of(registered, retired), AUDIT_STAMP, retrieverContext, false, true)
            .buildWithoutValidation();

    assertEquals(batch.getItems().size(), 1);
    assertEquals(batch.getItems().iterator().next().getUrn(), UrnUtils.getUrn(CHART_URN));
    List<Pair<MetadataChangeProposal, Exception>> rejected = batch.getRejectedProposals();
    assertEquals(rejected.size(), 1);
    assertEquals(rejected.get(0).getFirst(), retired);
    assertTrue(rejected.get(0).getSecond() instanceof RetiredNameException);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testDeleteOfRetiredNameIsANoOp(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    // The last names its urn only through its key, whose parent is of a retired type.
    MetadataChangeProposal keyOnlyDelete =
        keyOnlySchemaFieldOfRetiredParent().setChangeType(ChangeType.DELETE);
    keyOnlyDelete.removeAspect();
    List<MetadataChangeProposal> deletes =
        List.of(
            delete(RETIRED_ENTITY_URN, STATUS_ASPECT_NAME),
            delete(DATASET_URN, RETIRED_ASPECT),
            keyOnlyDelete);

    AspectsBatchImpl apiBatch =
        AspectsBatchImpl.builder()
            .mcps(deletes, AUDIT_STAMP, retrieverContext)
            .buildWithoutValidation();
    assertTrue(apiBatch.getItems().isEmpty());
    assertTrue(apiBatch.getRejectedProposals().isEmpty());

    AspectsBatchImpl queueBatch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(deletes, AUDIT_STAMP, retrieverContext, false, true)
            .buildWithoutValidation();
    assertTrue(queueBatch.getItems().isEmpty());
    assertTrue(queueBatch.getRejectedProposals().isEmpty());
  }

  /** Each item builder a write can go through, for one urn and aspect. */
  private Map<String, ThrowingRunnable> builders(
      String urn, String aspectName, RecordTemplate aspect, JsonPatch patch) {
    Urn parsed = UrnUtils.getUrn(urn);
    Map<String, ThrowingRunnable> builders = new LinkedHashMap<>();
    builders.put(
        "ChangeItemImpl from a proposal",
        () ->
            ChangeItemImpl.builder()
                .build(
                    upsert(urn, aspectName, aspect),
                    AUDIT_STAMP,
                    retrieverContext.getAspectRetriever()));
    builders.put(
        "ChangeItemImpl from its fields",
        () ->
            ChangeItemImpl.builder()
                .urn(parsed)
                .aspectName(aspectName)
                .recordTemplate(aspect)
                .auditStamp(AUDIT_STAMP)
                .build(retrieverContext.getAspectRetriever()));
    builders.put(
        "PatchItemImpl from a proposal",
        () -> PatchItemImpl.builder().build(patch(urn, aspectName, patch), AUDIT_STAMP, registry));
    builders.put(
        "PatchItemImpl from its fields",
        () ->
            PatchItemImpl.builder()
                .urn(parsed)
                .aspectName(aspectName)
                .patch(patch)
                .auditStamp(AUDIT_STAMP)
                .build(registry));
    builders.put(
        "ProposedItem",
        () -> ProposedItem.builder().build(upsert(urn, aspectName, aspect), AUDIT_STAMP, registry));
    return builders;
  }

  private static void assertRejectedAsRetired(
      String builder,
      ThrowingRunnable build,
      String entityType,
      @Nullable String retiredAspectName) {
    try {
      build.run();
    } catch (RetiredNameException e) {
      assertEquals(e.getEntityType(), entityType, builder);
      assertEquals(e.getAspectName(), retiredAspectName, builder);
      assertTrue(e.getMessage().contains("retired"), builder + ": " + e.getMessage());
      return;
    } catch (Throwable t) {
      fail(builder + " threw " + t + " instead of a RetiredNameException", t);
    }
    fail(builder + " built an item for a retired name");
  }

  private static void assertBuilds(String builder, ThrowingRunnable build) {
    try {
      build.run();
    } catch (Throwable t) {
      fail(builder + " rejected a registered name: " + t, t);
    }
  }

  private static MetadataChangeProposal upsert(
      String urn, String aspectName, RecordTemplate aspect) {
    return proposal(urn, aspectName, ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(aspect));
  }

  private static MetadataChangeProposal patch(String urn, String aspectName, JsonPatch patch) {
    return proposal(urn, aspectName, ChangeType.PATCH)
        .setAspect(GenericRecordUtils.serializePatch(patch));
  }

  private static MetadataChangeProposal delete(String urn, String aspectName) {
    return proposal(urn, aspectName, ChangeType.DELETE);
  }

  private static MetadataChangeProposal proposal(
      String urn, String aspectName, ChangeType changeType) {
    Urn parsed = UrnUtils.getUrn(urn);
    return new MetadataChangeProposal()
        .setEntityUrn(parsed)
        .setEntityType(parsed.getEntityType())
        .setAspectName(aspectName)
        .setChangeType(changeType);
  }

  /** A schema field proposal that names its urn only through its key, whose parent is retired. */
  private static MetadataChangeProposal keyOnlySchemaFieldOfRetiredParent() {
    return new MetadataChangeProposal()
        .setEntityType(SCHEMA_FIELD_ENTITY_NAME)
        .setEntityKeyAspect(
            GenericRecordUtils.serializeAspect(
                new SchemaFieldKey()
                    .setParent(UrnUtils.getUrn(RETIRED_ENTITY_URN))
                    .setFieldPath("col_a")))
        .setAspectName(STATUS_ASPECT_NAME)
        .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)))
        .setChangeType(ChangeType.UPSERT);
  }

  private static ChartInfo chartInfo() {
    return new ChartInfo()
        .setTitle("title")
        .setDescription("description")
        .setLastModified(new ChangeAuditStamps());
  }

  private static JsonPatch chartInfoPatch() {
    return Json.createPatchBuilder().add("/title", "new title").build();
  }

  private static JsonPatch statusPatch() {
    return Json.createPatchBuilder().add("/removed", true).build();
  }
}
