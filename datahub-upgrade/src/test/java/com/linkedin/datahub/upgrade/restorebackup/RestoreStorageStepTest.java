package com.linkedin.datahub.upgrade.restorebackup;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.util.RecordUtils;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.datahub.upgrade.restorebackup.backupreader.ReaderWrapper;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.UpdateAspectResult;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatcher;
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
  // Owners alice, with an owner type that isn't a string, and an owner of an entity type only a
  // newer version registered: from a newer version, but also invalid in another way.
  private static final String INVALID_OWNERSHIP_FROM_NEWER_VERSION =
      "{\"owners\":[{\"owner\":\"urn:li:corpuser:alice\",\"type\":5},"
          + "{\"owner\":\"urn:li:entityFromNewerBuild:bot\",\"type\":\"DATAOWNER\"}]}";
  // An owner type only a newer version defines, and an owner of an entity type only it registered.
  private static final String OWNERSHIP_WITH_NEWER_OWNER_TYPE_AND_REFERENCE =
      "{\"owners\":[{\"owner\":\"urn:li:corpuser:alice\",\"type\":\"OWNER_TYPE_FROM_NEWER_BUILD\"},"
          + "{\"owner\":\"urn:li:entityFromNewerBuild:bot\",\"type\":\"DATAOWNER\"}]}";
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
  // Writes wait for it; open unless a test holds the writes.
  private volatile CountDownLatch writeGate;

  @BeforeMethod
  public void setUp() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    written.clear();
    writeGate = new CountDownLatch(0);
    entityService = mock(EntityService.class);
    when(entityService.ingestAspects(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              writeGate.await(10, TimeUnit.SECONDS);
              written.add(urnOf(invocation.getArgument(1)));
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
    step.readerExecutable(readerOf(row(DATASET, OWNERSHIP_FROM_NEWER_VERSION, null)), context);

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
    // This version's write validation would reject an enum symbol only a newer version defines.
    step.readerExecutable(
        readerOf(
            row(OTHER_DATASET, OWNERSHIP_WITH_NEWER_OWNER_TYPE, null),
            row(DATASET, KNOWN_OWNERSHIP, null)),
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
    // The row isn't written; the other row is, and the reader doesn't fail.
    verify(entityService, never())
        .ingestAspects(
            any(OperationContext.class),
            argThat(writes(OTHER_DATASET)),
            anyBoolean(),
            anyBoolean());
    assertEquals(written, Set.of(DATASET));
  }

  @Test
  public void testWithoutEnumToleranceARowWithANewerEnumSymbolFailsTheRestore() {
    // Entity types tolerated, enum symbols not: the row is from a newer version (its reference),
    // but its enum symbol is written as before, and this version's write validation rejects it.
    UnknownDataHandlingsForTests.use(TolerantHandling.of(true, false, entityType -> true));

    final RuntimeException failure =
        expectThrows(
            RuntimeException.class,
            () ->
                step.readerExecutable(
                    readerOf(row(DATASET, OWNERSHIP_WITH_NEWER_OWNER_TYPE_AND_REFERENCE, null)),
                    context));

    assertTrue(failure.getCause().getCause() instanceof ValidationException);
    verify(report, never()).addLine(argThat((String line) -> line.contains(NOT_RESTORED)));
  }

  @Test
  public void testWaitsForTheRowsAfterTheLastFullBatch() throws Exception {
    // Fewer rows than a batch, so no batch boundary waits for them.
    runWithWritesHeld(
            () ->
                step.readerExecutable(
                    readerOf(
                        row(DATASET, KNOWN_OWNERSHIP, null),
                        row(OTHER_DATASET, KNOWN_OWNERSHIP, null)),
                    context))
        .get(10, TimeUnit.SECONDS);

    assertEquals(written, Set.of(DATASET, OTHER_DATASET));
  }

  @Test
  public void testAnotherFailedWriteFailsTheReaderAfterTheOtherWritesFinish() throws Exception {
    // Tolerance off: a failed write fails the reader, as before the tolerance.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    when(entityService.ingestAspects(
            any(OperationContext.class),
            argThat(writes(OTHER_DATASET)),
            anyBoolean(),
            anyBoolean()))
        .thenThrow(new IllegalStateException("database unavailable"));

    final CompletableFuture<Void> reader =
        runWithWritesHeld(
            () ->
                step.readerExecutable(
                    readerOf(
                        row(OTHER_DATASET, KNOWN_OWNERSHIP, null),
                        row(DATASET, KNOWN_OWNERSHIP, null)),
                    context));

    expectThrows(ExecutionException.class, () -> reader.get(10, TimeUnit.SECONDS));
    verify(report)
        .addLine(
            argThat((String line) -> line.startsWith("Failed to restore aspect ownership of ")));
    assertEquals(written, Set.of(DATASET));
  }

  @Test
  public void testANewerVersionRowInvalidInAnotherWayFailsTheReader() {
    // Not only values the newer version defines: written, and this version's validation rejects it.
    when(entityService.ingestAspects(
            any(OperationContext.class), argThat(writes(DATASET)), anyBoolean(), anyBoolean()))
        .thenThrow(
            new ValidationException(
                "Invalid format for aspect: dataset\n Cause: ERROR :: /owners/0/type :: 5 is not a"
                    + " string"));

    expectThrows(
        RuntimeException.class,
        () ->
            step.readerExecutable(
                readerOf(row(DATASET, INVALID_OWNERSHIP_FROM_NEWER_VERSION, null)), context));

    verify(report, never()).addLine(argThat((String line) -> line.contains(NOT_RESTORED)));
  }

  @Test
  public void testWaitsAfterEveryThousandWritesEvenWhenTheRowThereIsSkipped() {
    // A failed write in the first batch, and at row 1,000 a row that isn't written.
    final List<EbeanAspectV2> rows = new ArrayList<>();
    rows.add(row(OTHER_DATASET, KNOWN_OWNERSHIP, null));
    for (int i = 2; i < 1000; i++) {
      rows.add(row(filler(i), KNOWN_OWNERSHIP, null));
    }
    rows.add(row(filler(1000), OWNERSHIP_WITH_NEWER_OWNER_TYPE, null));
    for (int i = 1001; i <= 1500; i++) {
      rows.add(row(filler(i), KNOWN_OWNERSHIP, null));
    }
    when(entityService.ingestAspects(
            any(OperationContext.class),
            argThat(writes(OTHER_DATASET)),
            anyBoolean(),
            anyBoolean()))
        .thenThrow(new IllegalStateException("database unavailable"));

    expectThrows(
        RuntimeException.class,
        () ->
            step.readerExecutable(
                readerOf(rows.get(0), rows.subList(1, rows.size()).toArray(new EbeanAspectV2[0])),
                context));

    // The reader waited once 1,000 writes were pending (at row 1,001) and failed there: the rows
    // after it weren't written.
    assertEquals(written.size(), 999);
    verify(entityService, never())
        .ingestAspects(
            any(OperationContext.class), argThat(writes(filler(1002))), anyBoolean(), anyBoolean());
  }

  @Test
  public void testAWriteThatChangesNothingCountsAsRestored() {
    // The value is already stored, so the write returns no result.
    when(entityService.ingestAspects(
            any(OperationContext.class), argThat(writes(DATASET)), anyBoolean(), anyBoolean()))
        .thenReturn(List.of());

    step.readerExecutable(readerOf(row(DATASET, OWNERSHIP_FROM_NEWER_VERSION, null)), context);

    verify(report)
        .addLine(
            argThat(
                (String line) ->
                    line.startsWith("backup.parquet: " + RESTORED)
                        && line.contains("ownership of " + DATASET)));
  }

  @Test
  public void testARestoredSnapshotRowKeepsItsMarkerButNotAStaleNoOpFlag() {
    // System-update rewrites leave isNoOp=true on unchanged rows. Carried into the restore, it
    // would suppress the row's change event, so the row would miss search and the graph.
    final SystemMetadata stored =
        new SystemMetadata()
            .setRunId("old-run")
            .setProperties(
                new StringMap(
                    Map.of(
                        VersionSnapshotMarker.SYSTEM_METADATA_KEY,
                        DATASET.toString(),
                        "isNoOp",
                        "true")));

    step.readerExecutable(
        readerOf(row(DATASET, KNOWN_OWNERSHIP, RecordUtils.toJsonString(stored))), context);

    final SystemMetadata written = writtenItem(DATASET).getSystemMetadata();
    assertTrue(VersionSnapshotMarker.isSnapshotWrite(DATASET, written));
    assertEquals(written.getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertFalse(SystemMetadataUtils.isNoOp(written));
    assertNotEquals(written.getRunId(), "old-run");
  }

  @Test
  public void testReportsNothingForARowThisVersionKnows() {
    step.readerExecutable(readerOf(row(DATASET, KNOWN_OWNERSHIP, null)), context);

    verify(report, never()).addLine(argThat((String line) -> line.contains("newer version")));
  }

  @Test
  public void testStrictHandlingFailsOnAReferenceToAnUnknownEntityType() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    // As before the tolerance: the row is written as read, and this version's write validation
    // rejects the reference to an entity type it doesn't know.
    final RuntimeException failure =
        expectThrows(
            RuntimeException.class,
            () ->
                step.readerExecutable(
                    readerOf(row(DATASET, OWNERSHIP_FROM_NEWER_VERSION, null)), context));

    assertTrue(failure.getCause().getCause() instanceof ValidationException);
    verify(report, never()).addLine(argThat((String line) -> line.contains("newer version")));
  }

  @Test
  public void testWritesFailOnRejection() {
    step.readerExecutable(readerOf(row(DATASET, KNOWN_OWNERSHIP, null)), context);

    // As for an API request: a write that validation or the size limit rejects fails, and isn't
    // counted as restored.
    final ArgumentCaptor<AspectsBatch> batch = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(entityService)
        .ingestAspects(any(OperationContext.class), batch.capture(), eq(true), eq(true));
    assertTrue(batch.getValue().failsOnRejection());
  }

  @Test
  public void testAnInterruptWaitsForThePendingWritesThenFailsTheReader() throws Exception {
    writeGate = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicBoolean interruptFlag = new AtomicBoolean();
    final Thread reader =
        new Thread(
            () -> {
              try {
                step.readerExecutable(
                    readerOf(
                        row(DATASET, KNOWN_OWNERSHIP, null),
                        row(OTHER_DATASET, KNOWN_OWNERSHIP, null)),
                    context);
              } catch (Throwable t) {
                failure.set(t);
                interruptFlag.set(Thread.currentThread().isInterrupted());
              }
            });
    reader.start();
    Thread.sleep(300);
    reader.interrupt();
    Thread.sleep(300);
    assertTrue(reader.isAlive(), "the reader returned before its writes finished");

    writeGate.countDown();
    reader.join(10_000);

    assertEquals(written, Set.of(DATASET, OTHER_DATASET));
    assertTrue(failure.get().getCause() instanceof InterruptedException);
    assertTrue(interruptFlag.get());
  }

  @Test
  public void testAFailedWriteStillReportsTheRowsRestored() {
    when(entityService.ingestAspects(
            any(OperationContext.class),
            argThat(writes(OTHER_DATASET)),
            anyBoolean(),
            anyBoolean()))
        .thenThrow(new IllegalStateException("database unavailable"));

    expectThrows(
        RuntimeException.class,
        () ->
            step.readerExecutable(
                readerOf(
                    row(DATASET, OWNERSHIP_FROM_NEWER_VERSION, null),
                    row(OTHER_DATASET, KNOWN_OWNERSHIP, null)),
                context));

    verify(report)
        .addLine(
            argThat(
                (String line) ->
                    line.startsWith("backup.parquet: " + RESTORED)
                        && line.contains("ownership of " + DATASET)));
  }

  @Test
  public void testCountsTheRowsWrittenNotTheRowsRead() {
    // 2,001 rows read, one of them not written: two batches.
    final List<EbeanAspectV2> rows = new ArrayList<>();
    rows.add(row(OTHER_DATASET, OWNERSHIP_WITH_NEWER_OWNER_TYPE, null));
    for (int i = 1; i <= 2000; i++) {
      rows.add(row(filler(i), KNOWN_OWNERSHIP, null));
    }

    step.readerExecutable(
        readerOf(rows.get(0), rows.subList(1, rows.size()).toArray(new EbeanAspectV2[0])), context);

    verify(report).addLine("Successfully inserted 1000 rows");
    verify(report).addLine("Successfully inserted 2000 rows");
    verify(report, never()).addLine("Successfully inserted 1001 rows");
    verify(report, never()).addLine("Successfully inserted 2001 rows");
  }

  /**
   * Runs the reader with its writes held, checks it doesn't return before they may finish, then
   * lets them finish.
   */
  private CompletableFuture<Void> runWithWritesHeld(final Runnable reader)
      throws InterruptedException {
    writeGate = new CountDownLatch(1);
    final CompletableFuture<Void> done = CompletableFuture.runAsync(reader);
    // A reader that doesn't wait for its writes returns at once.
    Thread.sleep(300);
    assertFalse(done.isDone(), "the reader returned before its writes finished");
    writeGate.countDown();
    return done;
  }

  private Ownership writtenOwnership(final Urn urn) {
    return new Ownership(writtenItem(urn).getRecordTemplate().data());
  }

  private BatchItem writtenItem(final Urn urn) {
    final ArgumentCaptor<AspectsBatch> batch = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(entityService)
        .ingestAspects(any(OperationContext.class), batch.capture(), anyBoolean(), anyBoolean());
    assertEquals(urnOf(batch.getValue()), urn);
    return batch.getValue().getMCPItems().get(0);
  }

  private static Urn urnOf(final AspectsBatch batch) {
    return batch.getMCPItems().get(0).getUrn();
  }

  private static ArgumentMatcher<AspectsBatch> writes(final Urn urn) {
    return batch -> batch != null && urnOf(batch).equals(urn);
  }

  private static Urn filler(final int i) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,filler" + i + ",PROD)");
  }

  private static EbeanAspectV2 row(
      final Urn urn, final String ownership, final String systemMetadata) {
    return new EbeanAspectV2(
        urn.toString(),
        "ownership",
        0,
        ownership,
        new Timestamp(0),
        "urn:li:corpuser:datahub",
        null,
        systemMetadata);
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
