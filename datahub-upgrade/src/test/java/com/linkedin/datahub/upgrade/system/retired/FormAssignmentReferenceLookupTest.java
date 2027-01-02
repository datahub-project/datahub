package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.OLD_THING;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.OP_CONTEXT;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.criterion;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.negated;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.orFilter;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.row;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.stored;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;

import com.linkedin.form.DynamicFormAssignment;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.Test;

public class FormAssignmentReferenceLookupTest {

  private static final String FORM = "urn:li:form:f1";

  private final AspectDao aspectDao = mock(AspectDao.class);

  @Test
  public void testFindsTheTypeInTheAssignmentFilterAndNotOtherForms() {
    stored(
        aspectDao,
        "form",
        "dynamicFormAssignment",
        row(
            FORM,
            "dynamicFormAssignment",
            new DynamicFormAssignment()
                .setFilter(
                    orFilter(
                        criterion("_entityType", "dataset"),
                        negated(criterion("_entityType", "oldThing"))))),
        row(
            "urn:li:form:f2",
            "dynamicFormAssignment",
            new DynamicFormAssignment().setFilter(orFilter(criterion("_entityType", "dataset")))));

    RetiredReferenceFindings findings = new FormAssignmentReferenceLookup(aspectDao).find(run());

    assertEquals(findings.found(), 1);
    assertEquals(
        findings.samples(),
        List.of(
            new RetiredReferenceFindings.Sample(
                FORM,
                "dynamicFormAssignment.filter.or[1].and[0]: _entityType NOT EQUAL oldThing")));
  }

  @Test
  public void testAnUnreadableRecordCountsAsFailed() {
    stored(
        aspectDao,
        "form",
        "dynamicFormAssignment",
        EntityAspect.builder()
            .urn("urn:li:form:broken")
            .aspect("dynamicFormAssignment")
            .metadata("{not json")
            .build());

    RetiredReferenceFindings findings = new FormAssignmentReferenceLookup(aspectDao).find(run());

    assertEquals(findings.failed(), 1);
    assertEquals(findings.found(), 0);
  }

  @Test
  public void testRenewsTheLockWhileReading() {
    List<EntityAspect> rows = new ArrayList<>();
    for (int i = 0; i < 2 * StoredFilterReferenceLookup.RENEW_LOCK_EVERY; i++) {
      rows.add(
          row(
              "urn:li:form:" + i,
              "dynamicFormAssignment",
              new DynamicFormAssignment().setFilter(orFilter(criterion("platform", "x")))));
    }
    stored(aspectDao, "form", "dynamicFormAssignment", rows.toArray(EntityAspect[]::new));
    AtomicInteger renewals = new AtomicInteger();

    new FormAssignmentReferenceLookup(aspectDao)
        .find(
            new RetiredTombstoneRun(
                OP_CONTEXT,
                "run-1",
                OLD_THING,
                false,
                Map.of(),
                () -> {
                  renewals.incrementAndGet();
                  return true;
                }));

    assertEquals(renewals.get(), 2);
  }
}
