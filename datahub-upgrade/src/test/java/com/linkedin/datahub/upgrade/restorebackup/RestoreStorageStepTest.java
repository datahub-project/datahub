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
import static org.testng.Assert.assertFalse;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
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
            any(OperationContext.class), any(Urn.class), anyList(), any(AuditStamp.class), any()))
        .thenAnswer(
            invocation -> {
              writeGate.await(10, TimeUnit.SECONDS);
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
    // This version's write validation would reject an enum symbol only a newer version defines.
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
    // The row isn't written; the other row is, and the reader doesn't fail.
    verify(entityService, never())
        .ingestAspects(
            any(OperationContext.class),
            eq(OTHER_DATASET),
            anyList(),
            any(AuditStamp.class),
            any());
    assertEquals(written, Set.of(DATASET));
  }

  @Test
  public void testWithoutEnumToleranceARowWithANewerEnumSymbolIsWritten() {
    // Entity types tolerated, enum symbols not: the row is from a newer version (its reference),
    // but its enum symbol is written as before, and this version's write validation decides.
    UnknownDataHandlingsForTests.use(TolerantHandling.of(true, false, entityType -> true));

    step.readerExecutable(
        readerOf(row(DATASET, OWNERSHIP_WITH_NEWER_OWNER_TYPE_AND_REFERENCE)), context);

    verify(report, never()).addLine(argThat((String line) -> line.contains(NOT_RESTORED)));
    assertEquals(written, Set.of(DATASET));
  }

  @Test
  public void testWaitsForTheRowsAfterTheLastFullBatch() throws Exception {
    // Fewer rows than a batch, so no batch boundary waits for them.
    runWithWritesHeld(
            () ->
                step.readerExecutable(
                    readerOf(row(DATASET, KNOWN_OWNERSHIP), row(OTHER_DATASET, KNOWN_OWNERSHIP)),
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
            eq(OTHER_DATASET),
            anyList(),
            any(AuditStamp.class),
            any()))
        .thenThrow(new IllegalStateException("database unavailable"));

    final CompletableFuture<Void> reader =
        runWithWritesHeld(
            () ->
                step.readerExecutable(
                    readerOf(row(OTHER_DATASET, KNOWN_OWNERSHIP), row(DATASET, KNOWN_OWNERSHIP)),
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
            any(OperationContext.class), eq(DATASET), anyList(), any(AuditStamp.class), any()))
        .thenThrow(
            new ValidationException(
                "Invalid format for aspect: dataset\n Cause: ERROR :: /owners/0/type :: 5 is not a"
                    + " string"));

    expectThrows(
        RuntimeException.class,
        () ->
            step.readerExecutable(
                readerOf(row(DATASET, INVALID_OWNERSHIP_FROM_NEWER_VERSION)), context));

    verify(report, never()).addLine(argThat((String line) -> line.contains(NOT_RESTORED)));
  }

  @Test
  public void testWaitsAfterEveryThousandWritesEvenWhenTheRowThereIsSkipped() {
    // A failed write in the first batch, and at row 1,000 a row that isn't written.
    final List<EbeanAspectV2> rows = new ArrayList<>();
    rows.add(row(OTHER_DATASET, KNOWN_OWNERSHIP));
    for (int i = 2; i < 1000; i++) {
      rows.add(row(filler(i), KNOWN_OWNERSHIP));
    }
    rows.add(row(filler(1000), OWNERSHIP_WITH_NEWER_OWNER_TYPE));
    for (int i = 1001; i <= 1500; i++) {
      rows.add(row(filler(i), KNOWN_OWNERSHIP));
    }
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
                readerOf(rows.get(0), rows.subList(1, rows.size()).toArray(new EbeanAspectV2[0])),
                context));

    // The reader waited once 1,000 writes were pending (at row 1,001) and failed there: the rows
    // after it weren't written.
    assertEquals(written.size(), 999);
    verify(entityService, never())
        .ingestAspects(
            any(OperationContext.class), eq(filler(1002)), anyList(), any(AuditStamp.class), any());
  }

  @Test
  public void testAWriteThatChangesNothingCountsAsRestored() {
    // The value is already stored, so the write returns no result.
    when(entityService.ingestAspects(
            any(OperationContext.class), eq(DATASET), anyList(), any(AuditStamp.class), any()))
        .thenReturn(List.of());

    step.readerExecutable(readerOf(row(DATASET, OWNERSHIP_FROM_NEWER_VERSION)), context);

    verify(report)
        .addLine(
            argThat(
                (String line) ->
                    line.startsWith("backup.parquet: " + RESTORED)
                        && line.contains("ownership of " + DATASET)));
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
    @SuppressWarnings("unchecked")
    ArgumentCaptor<List<Pair<String, RecordTemplate>>> aspects =
        ArgumentCaptor.forClass((Class) List.class);
    verify(entityService)
        .ingestAspects(
            any(OperationContext.class), eq(urn), aspects.capture(), any(AuditStamp.class), any());
    return new Ownership(aspects.getValue().get(0).getSecond().data());
  }

  private static Urn filler(final int i) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,filler" + i + ",PROD)");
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
