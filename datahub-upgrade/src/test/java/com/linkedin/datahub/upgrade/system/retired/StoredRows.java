package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Outcome;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Result;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nullable;

/**
 * Latest stored aspect rows for tests, served as stored by a mock {@link AspectDao}: {@code
 * batchGet} without unknown-urn removal, and {@code streamAspects} by entity type and aspect.
 * {@link #writer()} edits them as the real writer edits primary storage.
 */
final class StoredRows {

  final AspectDao aspectDao = mock(AspectDao.class);
  private final Map<EntityAspectIdentifier, EntityAspect> rows = new LinkedHashMap<>();

  StoredRows() {
    when(aspectDao.batchGet(any(), anySet(), eq(false)))
        .thenAnswer(
            invocation -> {
              Set<EntityAspectIdentifier> keys = invocation.getArgument(1);
              Map<EntityAspectIdentifier, EntityAspect> found = new HashMap<>();
              keys.forEach(
                  key -> {
                    if (rows.containsKey(key)) {
                      found.put(key, rows.get(key));
                    }
                  });
              return found;
            });
    when(aspectDao.streamAspects(anyString(), anyString()))
        .thenAnswer(
            invocation -> {
              String prefix = "urn:li:" + invocation.getArgument(0) + ":";
              String aspect = invocation.getArgument(1);
              return List.copyOf(rows.values()).stream()
                  .filter(row -> row.getUrn().startsWith(prefix) && row.getAspect().equals(aspect));
            });
  }

  void put(String urn, String aspect, String metadata) {
    EntityAspect row = new EntityAspect();
    row.setUrn(urn);
    row.setAspect(aspect);
    row.setVersion(0);
    row.setMetadata(metadata);
    rows.put(new EntityAspectIdentifier(urn, aspect, 0), row);
  }

  @Nullable
  String get(String urn, String aspect) {
    EntityAspect row = rows.get(new EntityAspectIdentifier(urn, aspect, 0));
    return row == null ? null : row.getMetadata();
  }

  /** A writer that applies each edit to the stored aspect and stores the result. */
  FakeWriter writer() {
    return new FakeWriter();
  }

  /**
   * Runs {@code place} through the cleanup's handler, with {@link #writer()}, as a run that
   * deletes.
   *
   * @return the writer, with the aspects it changed
   */
  FakeWriter remove(RetiredReferencePlace place, RetiredTombstoneRun run) {
    RolloutFinishedCheck rollout = mock(RolloutFinishedCheck.class);
    when(rollout.recheck(any())).thenReturn(Optional.empty());
    FakeWriter writer = writer();
    RemoveRetiredReferencesHandler.builder()
        .places(List.of(place))
        .writer(writer)
        .entityService(mock(EntityService.class))
        .entityDeleter(mock(RetiredRecordDeleter.class))
        .rolloutFinishedCheck(rollout)
        .writeDelayMs(0)
        .writerPool(new RetiredWriterPool(1, ms -> {}, () -> 0L))
        .build()
        .handle(run);
    return writer;
  }

  /** A run for an entity-type tombstone of {@code oldThing}, with the given last record. */
  static RetiredTombstoneRun run(Map<String, String> previousRecord) {
    return new RetiredTombstoneRun(
        GraphEdgeReferenceLookupTest.OP_CONTEXT,
        "run-1",
        RetiredTombstone.ofEntityType("oldThing", false),
        false,
        previousRecord,
        () -> true);
  }

  static RetiredTombstoneRun run() {
    return run(Map.of());
  }

  /** Applies edits to the rows above, as the real writer applies them to primary storage. */
  final class FakeWriter extends RetiredReferenceRemover {
    final List<String> writes = new ArrayList<>();

    FakeWriter() {
      super(mock(EntityService.class), 1);
    }

    @Override
    public Result remove(OperationContext opContext, Urn urn, String aspectName, Edit edit) {
      String metadata = get(urn.toString(), aspectName);
      if (metadata == null) {
        return new Result(Outcome.NOTHING_TO_REMOVE, 0, null);
      }
      RecordTemplate stored =
          RecordUtils.toRecordTemplate(
              opContext
                  .getEntityRegistry()
                  .getEntitySpec(urn.getEntityType())
                  .getAspectSpec(aspectName)
                  .getDataTemplateClass(),
              metadata);
      if (!edit.apply(stored)) {
        return new Result(Outcome.NOTHING_TO_REMOVE, 0, null);
      }
      writes.add(urn + " " + aspectName);
      put(urn.toString(), aspectName, RecordUtils.toJsonString(stored));
      return new Result(Outcome.REMOVED, 0, null);
    }
  }
}
