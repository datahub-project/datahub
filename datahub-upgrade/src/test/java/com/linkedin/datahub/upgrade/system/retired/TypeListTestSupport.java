package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.OLD_THING;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.OP_CONTEXT;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Outcome;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Result;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Stored rows and a writer for the entity-type list place tests. */
final class TypeListTestSupport {

  /** The retired type's entity-type urn. */
  static final String OLD_THING_TYPE = "urn:li:entityType:datahub.oldThing";

  static final String DATASET_TYPE = "urn:li:entityType:datahub.dataset";

  private TypeListTestSupport() {}

  static RetiredTombstoneRun runWithPending(String store, String... entries) {
    Map<String, String> previous = new LinkedHashMap<>();
    for (int i = 0; i < entries.length; i++) {
      previous.put(RetiredRecordKeys.pending(store, i), entries[i]);
    }
    return new RetiredTombstoneRun(OP_CONTEXT, "run-2", OLD_THING, false, previous, () -> true);
  }

  static AspectRef ref(String urn, String aspect) {
    return new AspectRef(UrnUtils.getUrn(urn), aspect);
  }

  /** The strings of the list at {@code path} of {@code json}, or null when there is none. */
  static List<Object> listAt(String json, String... path) {
    DataMap map = RecordUtils.toDataMap(json);
    for (int i = 0; i < path.length - 1; i++) {
      map = (DataMap) map.get(path[i]);
    }
    DataList list = (DataList) map.get(path[path.length - 1]);
    return list == null ? null : List.copyOf(list);
  }

  /**
   * Rows of primary storage, served by a mocked {@link AspectDao}: {@code streamAspects} returns
   * the rows of the entity and aspect, and {@code batchGet} the rows asked for.
   */
  static final class Rows {
    final AspectDao aspectDao = mock(AspectDao.class);
    private final Map<EntityAspectIdentifier, EntityAspect> rows = new LinkedHashMap<>();

    Rows() {
      when(aspectDao.streamAspects(anyString(), anyString()))
          .thenAnswer(
              invocation -> {
                String prefix = "urn:li:" + invocation.getArgument(0) + ":";
                String aspect = invocation.getArgument(1);
                return rows.values().stream()
                    .filter(row -> row.getAspect().equals(aspect))
                    .filter(row -> row.getUrn().startsWith(prefix))
                    .toList()
                    .stream();
              });
      when(aspectDao.batchGet(any(), anySet(), eq(false)))
          .thenAnswer(
              invocation -> {
                Set<EntityAspectIdentifier> keys = invocation.getArgument(1);
                Map<EntityAspectIdentifier, EntityAspect> found = new HashMap<>();
                keys.stream()
                    .filter(rows::containsKey)
                    .forEach(key -> found.put(key, rows.get(key)));
                return found;
              });
    }

    Rows put(String urn, String aspect, String metadata) {
      rows.put(
          key(urn, aspect),
          EntityAspect.builder().urn(urn).aspect(aspect).version(0).metadata(metadata).build());
      return this;
    }

    String get(String urn, String aspect) {
      return rows.get(key(urn, aspect)).getMetadata();
    }

    /**
     * Applies the edit to the stored row and writes it back, as {@link RetiredReferenceRemover}
     * does; an edit that throws is rejected, and the row stays as it was.
     */
    RetiredReferenceRemover writer() {
      return TestRemovers.of(
          (opContext, urn, aspectName, edit) -> {
            EntityAspect row = rows.get(key(urn.toString(), aspectName));
            if (row == null) {
              return new Result(Outcome.NOTHING_TO_REMOVE, 0, null);
            }
            RecordTemplate stored = template(urn, aspectName, row.getMetadata());
            boolean changed;
            try {
              changed = edit.apply(stored);
            } catch (IllegalStateException e) {
              return new Result(Outcome.REJECTED, 0, e.getMessage());
            }
            if (!changed) {
              return new Result(Outcome.NOTHING_TO_REMOVE, 0, null);
            }
            put(urn.toString(), aspectName, RecordUtils.toJsonString(stored));
            return new Result(Outcome.REMOVED, 0, null);
          });
    }

    private static RecordTemplate template(Urn urn, String aspectName, String metadata) {
      return RecordUtils.toRecordTemplate(
          OP_CONTEXT
              .getEntityRegistry()
              .getEntitySpec(urn.getEntityType())
              .getAspectSpec(aspectName)
              .getDataTemplateClass(),
          metadata);
    }

    private static EntityAspectIdentifier key(String urn, String aspect) {
      return new EntityAspectIdentifier(urn, aspect, 0);
    }
  }
}
