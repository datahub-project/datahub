package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_RESULT_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.validation.CreateIfNotExistsValidator;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Runs the lock against a fake store that applies the two rules the real validators enforce: a
 * CREATE is dropped if the aspect exists, and a write with If-Version-Match is dropped if the
 * version moved.
 */
public class DeleteRetiredEntitiesLockTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final long TTL_MS = 60_000L;

  private EntityService<?> entityService;
  private DeleteRetiredEntitiesLock lock;
  private DataHubUpgradeResult stored;
  private long storedVersion;
  private long now;
  private Runnable beforeWrite;
  private boolean rowVersionOnly;
  private boolean nullWhenAbsent;
  private boolean dropWrites;
  private RuntimeException writeError;
  private Optional<String> createFilterHeader;
  private final List<ChangeType> writes = new ArrayList<>();

  @BeforeMethod
  public void setup() throws Exception {
    entityService = mock(EntityService.class);
    stored = null;
    storedVersion = 0;
    now = 1_000_000L;
    beforeWrite = () -> {};
    rowVersionOnly = false;
    nullWhenAbsent = false;
    dropWrites = false;
    writeError = null;
    createFilterHeader = Optional.empty();
    writes.clear();
    lock = new DeleteRetiredEntitiesLock(entityService, TTL_MS, () -> now);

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
              if (!dropWrites) {
                AspectsBatch batch = invocation.getArgument(1);
                apply(batch.getMCPItems().get(0));
              }
              return List.of();
            });
  }

  @Test
  public void testTakesAFreeLockByCreatingIt() {
    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-1"));

    assertEquals(writes, List.of(ChangeType.CREATE));
    assertEquals(stored.getState(), DataHubUpgradeState.IN_PROGRESS);
    assertEquals(holder(), "run-1");
    // A CREATE that loses the race is dropped quietly instead of logged as an ingest error.
    assertEquals(
        createFilterHeader, Optional.of(CreateIfNotExistsValidator.FILTER_EXCEPTION_VALUE));
  }

  @Test
  public void testReadsTheLockFromThePrimaryDatabase() throws Exception {
    OperationContext replicaContext = OP_CONTEXT.withReadPreference(ReadPreference.READ);
    assertEquals(
        replicaContext.getPrimaryStorageContext().getReadPreference(), ReadPreference.READ);

    assertTrue(lock.tryAcquire(replicaContext, "run-1"));
    assertTrue(lock.renew(replicaContext, "run-1"));
    lock.release(replicaContext, "run-1");

    ArgumentCaptor<OperationContext> contexts = ArgumentCaptor.forClass(OperationContext.class);
    verify(entityService, atLeastOnce())
        .getEntityV2(
            contexts.capture(), eq(DATA_HUB_UPGRADE_ENTITY_NAME), any(), anySet(), eq(false));
    for (OperationContext context : contexts.getAllValues()) {
      assertEquals(context.getPrimaryStorageContext().getReadPreference(), ReadPreference.PRIMARY);
    }
  }

  @Test
  public void testRejectsANonPositiveTtl() {
    expectThrows(
        IllegalArgumentException.class,
        () -> new DeleteRetiredEntitiesLock(entityService, 0, () -> now));
    expectThrows(
        IllegalArgumentException.class,
        () -> new DeleteRetiredEntitiesLock(entityService, -1, () -> now));
  }

  @Test
  public void testTreatsAMissingLockEntityAsFree() {
    nullWhenAbsent = true;

    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-1"));

    assertEquals(writes, List.of(ChangeType.CREATE));
  }

  @Test
  public void testTakesOverWithTheRowVersionWhenSystemMetadataHasNone() {
    rowVersionOnly = true;
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now - TTL_MS - 1);

    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertEquals(holder(), "run-2");
  }

  @Test
  public void testDoesNotTakeALockAnotherRunHolds() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now - 1_000);

    assertFalse(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertTrue(writes.isEmpty());
    assertEquals(holder(), "run-1");
  }

  @Test
  public void testTakesOverAStaleLock() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now - TTL_MS - 1);

    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertEquals(writes, List.of(ChangeType.UPSERT));
    assertEquals(holder(), "run-2");
  }

  @Test
  public void testTakesOverAReleasedLock() {
    store(DataHubUpgradeState.SUCCEEDED, "run-1", now);

    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertEquals(holder(), "run-2");
  }

  @Test
  public void testLosesWhenAnotherRunCreatesTheLockFirst() {
    beforeWrite =
        () -> {
          if (stored == null) {
            store(DataHubUpgradeState.IN_PROGRESS, "run-1", now);
          }
        };

    assertFalse(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertEquals(holder(), "run-1");
  }

  @Test
  public void testLosesWhenAnotherRunTakesOverTheStaleLockFirst() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now - TTL_MS - 1);
    beforeWrite =
        () -> {
          if ("run-1".equals(holder())) {
            store(DataHubUpgradeState.IN_PROGRESS, "run-3", now);
          }
        };

    assertFalse(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertEquals(holder(), "run-3");
  }

  @Test
  public void testRenewMovesTheExpiryForTheHolderOnly() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now);
    now += 30_000;

    assertTrue(lock.renew(OP_CONTEXT, "run-1"));
    assertEquals(stored.getTimestampMs().longValue(), now);

    assertFalse(lock.renew(OP_CONTEXT, "run-2"));
    assertEquals(holder(), "run-1");
  }

  @Test
  public void testRenewSkipsTheWriteUntilAThirdOfTheTtlHasPassed() {
    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-1"));

    assertTrue(lock.renew(OP_CONTEXT, "run-1"));
    now += TTL_MS / DeleteRetiredEntitiesLock.RENEW_EVERY_TTL_FRACTION - 1;
    assertTrue(lock.renew(OP_CONTEXT, "run-1"));
    assertEquals(writes, List.of(ChangeType.CREATE));

    now += 1;
    assertTrue(lock.renew(OP_CONTEXT, "run-1"));
    assertEquals(writes, List.of(ChangeType.CREATE, ChangeType.UPSERT));
    assertEquals(stored.getTimestampMs().longValue(), now);
  }

  @Test
  public void testRenewNoticesAResetRightAfterItsLastWrite() {
    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-1"));
    store(DataHubUpgradeState.SUCCEEDED, "run-1", now);

    assertFalse(lock.renew(OP_CONTEXT, "run-1"));
  }

  @Test
  public void testRenewNoticesATakeoverOnceTheLockCouldHaveGoneStale() {
    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-1"));
    now += TTL_MS + 1;
    store(DataHubUpgradeState.IN_PROGRESS, "run-2", now);

    assertFalse(lock.renew(OP_CONTEXT, "run-1"));
  }

  @Test
  public void testAHugeTtlDoesNotOverflowIntoAStaleLock() {
    lock = new DeleteRetiredEntitiesLock(entityService, Long.MAX_VALUE, () -> now);
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now - 1_000);

    assertFalse(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertEquals(holder(), "run-1");
  }

  @Test
  public void testRenewFailsOnceAnotherRunTookOver() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-2", now);

    assertFalse(lock.renew(OP_CONTEXT, "run-1"));
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testReleaseFreesTheLockForTheHolderOnly() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now);

    lock.release(OP_CONTEXT, "run-2");
    assertEquals(stored.getState(), DataHubUpgradeState.IN_PROGRESS);

    lock.release(OP_CONTEXT, "run-1");
    assertEquals(stored.getState(), DataHubUpgradeState.SUCCEEDED);
    assertFalse(lock.renew(OP_CONTEXT, "run-1"));
    assertTrue(lock.tryAcquire(OP_CONTEXT, "run-2"));
  }

  @Test
  public void testReleaseDoesNotThrowWhenTheStoreFails() throws Exception {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now);
    when(entityService.getEntityV2(
            any(), eq(DATA_HUB_UPGRADE_ENTITY_NAME), any(), anySet(), eq(false)))
        .thenThrow(new IllegalStateException("database down"));

    lock.release(OP_CONTEXT, "run-1");
  }

  @Test
  public void testAcquireFailsLoudlyWhenTheLockCannotBeRead() throws Exception {
    when(entityService.getEntityV2(
            any(), eq(DATA_HUB_UPGRADE_ENTITY_NAME), any(), anySet(), eq(false)))
        .thenThrow(new IllegalStateException("database down"));

    expectThrows(IllegalStateException.class, () -> lock.tryAcquire(OP_CONTEXT, "run-1"));
  }

  @Test
  public void testAcquireThrowsWhenTheWriteFailsAndNoRunTookTheLock() {
    writeError = new IllegalStateException("database down");

    IllegalStateException e =
        expectThrows(IllegalStateException.class, () -> lock.tryAcquire(OP_CONTEXT, "run-1"));

    assertSame(e.getCause(), writeError);
    assertNull(stored);
  }

  @Test
  public void testAcquireThrowsWhenTheWriteIsDroppedWithoutAnError() {
    dropWrites = true;

    expectThrows(IllegalStateException.class, () -> lock.tryAcquire(OP_CONTEXT, "run-1"));
  }

  @Test
  public void testAFailedTakeoverIsNotBlamedOnTheStaleHolder() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now - TTL_MS - 1);
    dropWrites = true;

    expectThrows(IllegalStateException.class, () -> lock.tryAcquire(OP_CONTEXT, "run-2"));
  }

  @Test
  public void testAWriteThatThrowsAfterLosingTheRaceReturnsFalse() {
    beforeWrite = () -> store(DataHubUpgradeState.IN_PROGRESS, "run-1", now);
    writeError = new IllegalStateException("Expected version 0, actual version 1");

    assertFalse(lock.tryAcquire(OP_CONTEXT, "run-2"));

    assertEquals(holder(), "run-1");
  }

  @Test
  public void testRenewKeepsTheLockWhenItsWriteFails() {
    store(DataHubUpgradeState.IN_PROGRESS, "run-1", now);
    long renewedAt = now;
    now += 30_000;
    dropWrites = true;

    assertTrue(lock.renew(OP_CONTEXT, "run-1"));

    assertEquals(stored.getTimestampMs().longValue(), renewedAt);
  }

  private void apply(MCPItem item) {
    Optional<String> expectedVersion =
        item.getHeader(ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH);
    if (item.getChangeType() == ChangeType.CREATE) {
      createFilterHeader = item.getHeader(CreateIfNotExistsValidator.FILTER_EXCEPTION_HEADER);
      if (stored != null) {
        return;
      }
    }
    if (expectedVersion.isPresent()
        && !expectedVersion.get().equals(String.valueOf(storedVersion))) {
      return;
    }
    writes.add(item.getChangeType());
    stored = item.getAspect(DataHubUpgradeResult.class);
    storedVersion++;
  }

  private void store(DataHubUpgradeState state, String holder, long timestampMs) {
    stored =
        new DataHubUpgradeResult()
            .setState(state)
            .setTimestampMs(timestampMs)
            .setResult(new StringMap(Map.of(DeleteRetiredEntitiesLock.HOLDER_KEY, holder)));
    storedVersion++;
  }

  private String holder() {
    return stored == null ? null : stored.getResult().get(DeleteRetiredEntitiesLock.HOLDER_KEY);
  }

  private EntityResponse response() {
    if (stored == null && nullWhenAbsent) {
      return null;
    }
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    if (stored != null) {
      EnvelopedAspect enveloped =
          new EnvelopedAspect()
              .setName(DATA_HUB_UPGRADE_RESULT_ASPECT_NAME)
              .setValue(new Aspect(stored.data()));
      if (rowVersionOnly) {
        enveloped.setVersion(storedVersion);
      } else {
        enveloped.setSystemMetadata(new SystemMetadata().setVersion(String.valueOf(storedVersion)));
      }
      aspects.put(DATA_HUB_UPGRADE_RESULT_ASPECT_NAME, enveloped);
    }
    return new EntityResponse().setEntityName(DATA_HUB_UPGRADE_ENTITY_NAME).setAspects(aspects);
  }
}
