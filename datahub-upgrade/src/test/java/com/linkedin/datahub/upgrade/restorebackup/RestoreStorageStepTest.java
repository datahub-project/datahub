package com.linkedin.datahub.upgrade.restorebackup;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.datahub.upgrade.restorebackup.backupreader.ReaderWrapper;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.UpdateAspectResult;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.sql.Timestamp;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RestoreStorageStepTest {

  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,restored,PROD)");
  private static final Urn OTHER_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,other,PROD)");
  // Owners alice and an owner of an entity type only a newer version registered.
  private static final String OWNERSHIP_FROM_NEWER_VERSION =
      "{\"owners\":[{\"owner\":\"urn:li:corpuser:alice\",\"type\":\"DATAOWNER\"},"
          + "{\"owner\":\"urn:li:entityFromNewerBuild:bot\",\"type\":\"DATAOWNER\"}]}";
  // An owner type only a newer version defines.
  private static final String OWNERSHIP_WITH_NEWER_OWNER_TYPE =
      "{\"owners\":[{\"owner\":\"urn:li:corpuser:alice\",\"type\":\"OWNER_TYPE_FROM_NEWER_BUILD\"}]}";
  private static final String KNOWN_OWNERSHIP =
      "{\"owners\":[{\"owner\":\"urn:li:corpuser:alice\",\"type\":\"DATAOWNER\"}]}";
  private static final String RESTORED = "rows written by a newer version, restored";
  private static final String NOT_RESTORED = "not restored";

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  // Urns whose write finished.
  private final Set<Urn> written = ConcurrentHashMap.newKeySet();
  private EntityService<?> entityService;
  private UpgradeContext context;
  private UpgradeReport report;
  private RestoreStorageStep step;

  @BeforeMethod
  public void setUp() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    written.clear();
    entityService = mock(EntityService.class);
    when(entityService.ingestAspects(
            any(OperationContext.class), any(Urn.class), anyList(), any(AuditStamp.class), any()))
        .thenAnswer(
            invocation -> {
              // Slower than the reader, as a real write is: the step must still wait for it.
              Thread.sleep(50);
              written.add(invocation.getArgument(1));
              return List.of(mock(UpdateAspectResult.class));
            });
    report = mock(UpgradeReport.class);
    context = mock(UpgradeContext.class);
    when(context.opContext()).thenReturn(opContext);
    when(context.report()).thenReturn(report);
    step = new RestoreStorageStep(entityService, opContext.getEntityRegistry());
  }

  @AfterMethod
  public void tearDown() {
    step.shutdown();
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testReportsARowRestoredWithoutTheNewerVersionsReferences() {
    // The table is cleared before the restore, so the references the read leaves out are lost:
    // the report names the row.
    step.readerExecutable(readerOf(row(DATASET, OWNERSHIP_FROM_NEWER_VERSION)), context);

    // One summary line per backup file: rows per aspect, and examples.
    verify(report)
        .addLine(
            argThat(
                (String line) ->
                    line.startsWith("backup.parquet: " + RESTORED)
                        && line.contains("{ownership=1}")
                        && line.contains("ownership of " + DATASET)));
    assertEquals(writtenOwnership(DATASET).getOwners().size(), 1);
  }

  @Test
  public void testReportsARowWithANewerEnumSymbolAsNotRestored() {
    // This version's write validation rejects an enum symbol only a newer version defines.
    when(entityService.ingestAspects(
            any(OperationContext.class),
            eq(OTHER_DATASET),
            anyList(),
            any(AuditStamp.class),
            any()))
        .thenThrow(
            new ValidationException(
                "Invalid format for aspect: dataset\n Cause: ERROR :: /owners/0/type ::"
                    + " \"OWNER_TYPE_FROM_NEWER_BUILD\" is not an enum symbol"));

    step.readerExecutable(
        readerOf(
            row(OTHER_DATASET, OWNERSHIP_WITH_NEWER_OWNER_TYPE), row(DATASET, KNOWN_OWNERSHIP)),
        context);

    verify(report)
        .addLine(
            argThat(
                (String line) ->
                    line.startsWith("backup.parquet: ")
                        && line.contains(NOT_RESTORED)
                        && line.contains("{ownership=1}")
                        && line.contains("ownership of " + OTHER_DATASET)));
    verify(report, never()).addLine(argThat((String line) -> line.contains(RESTORED)));
    // The other row is restored, and the reader doesn't fail.
    assertEquals(written, Set.of(DATASET));
  }

  @Test
  public void testWaitsForTheRowsAfterTheLastFullBatch() {
    // Fewer rows than a batch, so no batch boundary waits for them.
    step.readerExecutable(
        readerOf(row(DATASET, KNOWN_OWNERSHIP), row(OTHER_DATASET, KNOWN_OWNERSHIP)), context);

    assertEquals(written, Set.of(DATASET, OTHER_DATASET));
  }

  @Test
  public void testAnotherFailedWriteFailsTheReaderAfterTheOtherWritesFinish() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    when(entityService.ingestAspects(
            any(OperationContext.class),
            eq(OTHER_DATASET),
            anyList(),
            any(AuditStamp.class),
            any()))
        .thenThrow(new IllegalStateException("database unavailable"));

    expectThrows(
        RuntimeException.class,
        () ->
            step.readerExecutable(
                readerOf(row(OTHER_DATASET, KNOWN_OWNERSHIP), row(DATASET, KNOWN_OWNERSHIP)),
                context));

    verify(report)
        .addLine(
            argThat((String line) -> line.startsWith("Failed to restore aspect ownership of ")));
    assertEquals(written, Set.of(DATASET));
  }

  @Test
  public void testANewerVersionRowFailingForAnotherReasonFailsTheReader() {
    when(entityService.ingestAspects(
            any(OperationContext.class), eq(DATASET), anyList(), any(AuditStamp.class), any()))
        .thenThrow(new IllegalStateException("database unavailable"));

    expectThrows(
        RuntimeException.class,
        () -> step.readerExecutable(readerOf(row(DATASET, OWNERSHIP_FROM_NEWER_VERSION)), context));

    verify(report, never()).addLine(argThat((String line) -> line.contains(NOT_RESTORED)));
  }

  @Test
  public void testReportsNothingForARowThisVersionKnows() {
    step.readerExecutable(readerOf(row(DATASET, KNOWN_OWNERSHIP)), context);

    verify(report, never()).addLine(argThat((String line) -> line.contains("newer version")));
  }

  @Test
  public void testStrictHandlingReportsNothing() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    step.readerExecutable(readerOf(row(DATASET, OWNERSHIP_FROM_NEWER_VERSION)), context);

    // Restored as before the tolerance: the row is written as read, with nothing reported.
    verify(report, never()).addLine(argThat((String line) -> line.contains("newer version")));
    assertEquals(writtenOwnership(DATASET).getOwners().size(), 2);
  }

  private Ownership writtenOwnership(final Urn urn) {
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Pair<String, RecordTemplate>>> aspects =
        ArgumentCaptor.forClass((Class) List.class);
    verify(entityService)
        .ingestAspects(
            any(OperationContext.class), eq(urn), aspects.capture(), any(AuditStamp.class), any());
    return new Ownership(aspects.getValue().get(0).getSecond().data());
  }

  private static EbeanAspectV2 row(final Urn urn, final String ownership) {
    return new EbeanAspectV2(
        urn.toString(),
        "ownership",
        0,
        ownership,
        new Timestamp(0),
        "urn:li:corpuser:datahub",
        null,
        null);
  }

  private static ReaderWrapper<?> readerOf(final EbeanAspectV2 first, final EbeanAspectV2... rest) {
    ReaderWrapper<?> reader = mock(ReaderWrapper.class);
    final EbeanAspectV2[] next = new EbeanAspectV2[rest.length + 1];
    System.arraycopy(rest, 0, next, 0, rest.length);
    when(reader.next()).thenReturn(first, next);
    when(reader.getFileName()).thenReturn("backup.parquet");
    return reader;
  }
}
