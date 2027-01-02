package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_ENTITY_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.upgrade.RetiredCleanupHistory;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.UnaryOperator;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Runs the store against a fake that applies the rules the real validators enforce: a CREATE is
 * dropped if the aspect exists, and a write with If-Version-Match is dropped if the version moved.
 */
public class EntityRetiredCleanupHistoryStoreTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone CONSTRAINT =
      RetiredTombstone.ofEntityType("constraint", false);

  private EntityService<?> entityService;
  private EntityRetiredCleanupHistoryStore store;
  private RetiredCleanupHistory stored;
  private long storedVersion;
  private Runnable beforeWrite;
  private RuntimeException writeError;
  private final List<String> writes = new ArrayList<>();

  @BeforeMethod
  public void setup() throws Exception {
    entityService = mock(EntityService.class);
    stored = null;
    storedVersion = 0;
    beforeWrite = () -> {};
    writeError = null;
    writes.clear();
    store = new EntityRetiredCleanupHistoryStore(entityService, () -> 5L);

    when(entityService.getEntityV2(
            any(), eq(DATA_HUB_UPGRADE_ENTITY_NAME), any(), anySet(), eq(false)))
        .thenAnswer(invocation -> response());
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), eq(false)))
        .thenAnswer(
            invocation -> {
              beforeWrite.run();
              if (writeError != null) {
                throw writeError;
              }
              AspectsBatch batch = invocation.getArgument(1);
              apply(batch.getMCPItems().get(0));
              return List.of();
            });
  }

  @Test
  public void testReadsAnEmptyHistoryWhenNoneIsStored() {
    RetiredCleanupHistory history = store.read(OP_CONTEXT);

    assertTrue(history.getReleases().isEmpty());
    assertTrue(history.getTombstones().isEmpty());
  }

  @Test
  public void testCreatesTheHistoryThenReplacesItAtTheVersionItRead() {
    store.update(OP_CONTEXT, record("v1.0.0"));
    RetiredCleanupHistory updated = store.update(OP_CONTEXT, record("v1.1.0"));

    assertEquals(writes, List.of("CREATE", "UPSERT@1"));
    assertEquals(updated.getReleases().size(), 2);
    assertEquals(store.read(OP_CONTEXT), updated);
    assertEquals(
        store.read(OP_CONTEXT).getReleases().get(1).getTombstones(), List.of("constraint"));
  }

  @Test
  public void testWritesNothingWhenTheChangeChangesNothing() {
    store.update(OP_CONTEXT, record("v1.0.0"));

    store.update(OP_CONTEXT, record("v1.0.0"));

    assertEquals(writes, List.of("CREATE"));
  }

  @Test
  public void testRetriesFromAFreshReadWhenAnotherRunWroteFirst() {
    store.update(OP_CONTEXT, record("v1.0.0"));
    beforeWrite =
        () -> {
          beforeWrite = () -> {};
          stored = RetiredCleanupRules.withRelease(copy(stored), "v1.0.1", List.of(), 0L);
          storedVersion++;
        };

    RetiredCleanupHistory updated = store.update(OP_CONTEXT, record("v1.1.0"));

    assertEquals(
        updated.getReleases().stream().map(r -> r.getVersion()).toList(),
        List.of("v1.0.0", "v1.0.1", "v1.1.0"));
    assertEquals(store.read(OP_CONTEXT), updated);
  }

  @Test
  public void testFailsAtOnceWhenTheWriteItselfFails() {
    writeError = new IllegalStateException("database down");

    IllegalStateException e =
        expectThrows(IllegalStateException.class, () -> store.update(OP_CONTEXT, record("v1")));

    assertEquals(e.getCause(), writeError);
    // Nobody else wrote, so a retry would fail the same way.
    verify(entityService, times(1))
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), eq(false));
  }

  @Test
  public void testGivesUpAfterLosingEveryAttempt() {
    store.update(OP_CONTEXT, record("v1.0.0"));
    beforeWrite = () -> storedVersion++;

    expectThrows(IllegalStateException.class, () -> store.update(OP_CONTEXT, record("v1.1.0")));

    assertEquals(writes, List.of("CREATE"));
    verify(entityService, times(1 + EntityRetiredCleanupHistoryStore.MAX_ATTEMPTS))
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), eq(false));
  }

  @Test
  public void testAFailedReadIsReported() throws Exception {
    when(entityService.getEntityV2(
            any(), eq(DATA_HUB_UPGRADE_ENTITY_NAME), any(), anySet(), eq(false)))
        .thenThrow(new IllegalStateException("read failed"));

    expectThrows(IllegalStateException.class, () -> store.read(OP_CONTEXT));
    expectThrows(IllegalStateException.class, () -> store.update(OP_CONTEXT, record("v1")));
  }

  private static UnaryOperator<RetiredCleanupHistory> record(String version) {
    return history -> RetiredCleanupRules.withRelease(history, version, List.of(CONSTRAINT), 0L);
  }

  private void apply(MCPItem item) {
    if (item.getChangeType() == ChangeType.CREATE && stored != null) {
      return;
    }
    Optional<String> expectedVersion =
        item.getHeader(ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH);
    if (expectedVersion.isPresent()
        && !expectedVersion.get().equals(String.valueOf(storedVersion))) {
      return;
    }
    writes.add(item.getChangeType() + expectedVersion.map(v -> "@" + v).orElse(""));
    stored = item.getAspect(RetiredCleanupHistory.class);
    storedVersion++;
  }

  private EntityResponse response() {
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    if (stored != null) {
      aspects.put(
          EntityRetiredCleanupHistoryStore.ASPECT_NAME,
          new EnvelopedAspect()
              .setName(EntityRetiredCleanupHistoryStore.ASPECT_NAME)
              .setValue(new Aspect(copy(stored).data()))
              .setSystemMetadata(new SystemMetadata().setVersion(String.valueOf(storedVersion))));
    }
    return new EntityResponse().setEntityName(DATA_HUB_UPGRADE_ENTITY_NAME).setAspects(aspects);
  }

  private static RetiredCleanupHistory copy(RetiredCleanupHistory history) {
    try {
      return history.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }
}
