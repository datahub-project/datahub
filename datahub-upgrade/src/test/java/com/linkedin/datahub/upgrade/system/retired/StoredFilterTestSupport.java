package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.when;

import com.datahub.util.RecordUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;

/** Rows, filters and runs for the stored-filter lookup tests. */
final class StoredFilterTestSupport {

  static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  static final RetiredTombstone OLD_THING = RetiredTombstone.ofEntityType("oldThing", false);

  private StoredFilterTestSupport() {}

  static RetiredTombstoneRun run() {
    return new RetiredTombstoneRun(OP_CONTEXT, "run-1", OLD_THING, false, Map.of(), () -> true);
  }

  /** Makes {@code aspectDao} return {@code rows} for every read of the aspect. */
  static void stored(AspectDao aspectDao, String entity, String aspect, EntityAspect... rows) {
    when(aspectDao.streamAspects(entity, aspect)).thenAnswer(invocation -> List.of(rows).stream());
  }

  static EntityAspect row(String urn, String aspect, RecordTemplate value) {
    return EntityAspect.builder()
        .urn(urn)
        .aspect(aspect)
        .version(0)
        .metadata(RecordUtils.toJsonString(value))
        .build();
  }

  /** One OR branch per argument; each criterion is its own AND branch. */
  static Filter orFilter(Criterion... criteria) {
    ConjunctiveCriterionArray or = new ConjunctiveCriterionArray();
    for (Criterion criterion : criteria) {
      or.add(new ConjunctiveCriterion().setAnd(new CriterionArray(List.of(criterion))));
    }
    return new Filter().setOr(or);
  }

  static Criterion criterion(String field, String... values) {
    return new Criterion()
        .setField(field)
        .setCondition(Condition.EQUAL)
        .setValues(new StringArray(List.of(values)));
  }

  static Criterion negated(Criterion criterion) {
    return criterion.setNegated(true);
  }
}
