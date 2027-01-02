package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import com.linkedin.policy.StructuredPropertyCriterionValue;
import com.linkedin.policy.StructuredPropertyCriterionValueArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PolicyReferenceLookupTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone OLD_THING =
      RetiredTombstone.ofEntityType("oldThing", false);
  private static final String POLICY = "urn:li:dataHubPolicy:p1";

  private AspectDao aspectDao;

  @BeforeMethod
  public void setup() {
    aspectDao = mock(AspectDao.class);
  }

  @DataProvider
  public Object[][] placesThatNameTheType() {
    return new Object[][] {
      {
        "TYPE criterion",
        resources().setFilter(filter(criterion("TYPE", PolicyMatchCondition.EQUALS, "oldThing"))),
        "resources.filter.criteria[0]: TYPE EQUALS oldThing"
      },
      {
        "RESOURCE_TYPE criterion, any case",
        resources()
            .setFilter(
                filter(
                    criterion("URN", PolicyMatchCondition.EQUALS, "urn:li:dataset:x"),
                    criterion("resource_type", PolicyMatchCondition.EQUALS, "OLDTHING"))),
        "resources.filter.criteria[1]: resource_type EQUALS OLDTHING"
      },
      {
        "URN criterion",
        resources()
            .setFilter(
                filter(
                    criterion(
                        "URN",
                        PolicyMatchCondition.EQUALS,
                        "urn:li:dataset:x",
                        "urn:li:oldThing:a"))),
        "resources.filter.criteria[0]: URN EQUALS urn:li:oldThing:a"
      },
      {
        "RESOURCE_URN criterion with a urn nested in another urn's key",
        resources()
            .setFilter(
                filter(
                    criterion(
                        "RESOURCE_URN",
                        PolicyMatchCondition.EQUALS,
                        "urn:li:schemaField:(urn:li:oldThing:a,col)"))),
        "resources.filter.criteria[0]: RESOURCE_URN EQUALS urn:li:schemaField:(urn:li:oldThing:a,col)"
      },
      {
        "NOT_EQUALS criterion",
        resources()
            .setFilter(filter(criterion("TYPE", PolicyMatchCondition.NOT_EQUALS, "oldThing"))),
        "resources.filter.criteria[0]: TYPE NOT_EQUALS oldThing"
      },
      {
        "privilege constraint",
        resources()
            .setFilter(filter(criterion("TYPE", PolicyMatchCondition.EQUALS, "dataset")))
            .setPrivilegeConstraints(
                filter(criterion("URN", PolicyMatchCondition.EQUALS, "urn:li:oldThing:a"))),
        "resources.privilegeConstraints.criteria[0]: URN EQUALS urn:li:oldThing:a"
      },
      {
        "structured property value",
        resources().setFilter(filter(propertyCriterion("urn:li:dataset:x", "urn:li:oldThing:a"))),
        "resources.filter.criteria[0]: STRUCTURED_PROPERTY EQUALS urn:li:oldThing:a"
      },
      {
        "structured property value with the urn nested in another urn's key",
        resources()
            .setFilter(filter(propertyCriterion("urn:li:schemaField:(urn:li:oldThing:a,col)"))),
        "resources.filter.criteria[0]: STRUCTURED_PROPERTY EQUALS"
            + " urn:li:schemaField:(urn:li:oldThing:a,col)"
      },
      {"legacy resources.type", resources().setType("oldThing"), "resources.type: oldThing"},
      {
        "legacy resources.resources, also next to a filter",
        resources()
            .setFilter(filter(criterion("TYPE", PolicyMatchCondition.EQUALS, "dataset")))
            .setResources(new StringArray("urn:li:dataset:x", "urn:li:oldThing:a")),
        "resources.resources: urn:li:oldThing:a"
      },
    };
  }

  @Test(dataProvider = "placesThatNameTheType")
  public void testFindsEachPlaceThatNamesTheType(
      String description, DataHubResourceFilter resources, String expectedPlace) {
    stored(row(POLICY, policy("ACTIVE", resources)));

    RetiredReferenceFindings findings = lookup().find(run(false));

    assertEquals(findings.found(), 1, description);
    assertEquals(
        findings.samples(), List.of(new RetiredReferenceFindings.Sample(POLICY, expectedPlace)));
  }

  @Test
  public void testAnInactivePolicyCounts() {
    stored(
        row(
            POLICY,
            policy(
                "INACTIVE",
                resources()
                    .setFilter(
                        filter(criterion("TYPE", PolicyMatchCondition.EQUALS, "oldThing"))))));

    assertEquals(lookup().find(run(false)).found(), 1);
  }

  @Test
  public void testPoliciesThatDoNotNameTheTypeAreNotFound() {
    stored(
        row(POLICY, policy("ACTIVE", null)),
        row(
            "urn:li:dataHubPolicy:p2",
            policy(
                "ACTIVE",
                resources()
                    .setType("dataset")
                    .setResources(new StringArray("urn:li:dataset:x"))
                    .setFilter(
                        filter(
                            criterion("TYPE", PolicyMatchCondition.EQUALS, "dataset"),
                            // Another type whose name starts with the retired one.
                            criterion("URN", PolicyMatchCondition.EQUALS, "urn:li:oldThingV2:a"),
                            // The name is a type only in a type criterion.
                            criterion("TAG", PolicyMatchCondition.EQUALS, "oldThing"))))));

    RetiredReferenceFindings findings = lookup().find(run(false));

    assertEquals(findings.found(), 0);
    assertTrue(findings.samples().isEmpty());
    assertEquals(findings.failed(), 0);
  }

  @Test
  public void testEachPlaceInAPolicyIsOneReference() {
    stored(
        row(
            POLICY,
            policy(
                "ACTIVE",
                resources()
                    .setType("oldThing")
                    .setFilter(
                        filter(criterion("TYPE", PolicyMatchCondition.EQUALS, "oldThing"))))));

    RetiredReferenceFindings findings = lookup().find(run(false));

    assertEquals(findings.found(), 2);
    assertEquals(
        findings.samples().stream().map(RetiredReferenceFindings.Sample::field).toList(),
        List.of("resources.filter.criteria[0]: TYPE EQUALS oldThing", "resources.type: oldThing"));
  }

  @Test
  public void testAnUnreadablePolicyCountsAsFailed() {
    stored(
        EntityAspect.builder()
            .urn("urn:li:dataHubPolicy:broken")
            .aspect("dataHubPolicyInfo")
            .metadata("{not json")
            .build(),
        row(POLICY, policy("ACTIVE", resources().setType("oldThing"))));

    RetiredReferenceFindings findings = lookup().find(run(false));

    assertEquals(findings.failed(), 1);
    assertEquals(findings.found(), 1);
  }

  @Test
  public void testRenewsTheLockWhileReading() {
    List<EntityAspect> rows = new ArrayList<>();
    for (int i = 0; i < 2 * PolicyReferenceLookup.RENEW_LOCK_EVERY; i++) {
      rows.add(row("urn:li:dataHubPolicy:" + i, policy("ACTIVE", null)));
    }
    stored(rows.toArray(EntityAspect[]::new));
    AtomicInteger renewals = new AtomicInteger();

    lookup()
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

  @Test
  public void testThePolicyCheckSkipsARealRunAndOnlyRecordsInReportOnly() {
    stored(
        row(
            POLICY,
            policy(
                "ACTIVE",
                resources()
                    .setFilter(
                        filter(criterion("TYPE", PolicyMatchCondition.EQUALS, "oldThing"))))));
    RetiredReferenceLookupsCheck check =
        new RetiredReferenceLookupsCheck("policies", List.of(lookup()), Set.of());
    RetiredTombstoneRun real = run(false);
    RetiredTombstoneRun reportOnly = run(true);

    assertEquals(check.skipReason(real), Optional.of("references found: policies=1"));
    assertEquals(check.skipReason(reportOnly), Optional.empty());

    assertEquals(real.getReport().get("count.policies.found"), "1");
    assertEquals(real.getReport().get("policies.level"), "STOP");
    assertEquals(real.getReport().get("policies.sample.0"), POLICY);
    assertEquals(
        real.getReport().get("policies.sample.0.field"),
        "resources.filter.criteria[0]: TYPE EQUALS oldThing");
    assertEquals(reportOnly.getReport(), real.getReport());
    RetiredReferenceLookupsCheckTest.assertFollowsTheConvention(real.getReport());
  }

  private PolicyReferenceLookup lookup() {
    return new PolicyReferenceLookup(aspectDao);
  }

  private void stored(EntityAspect... rows) {
    when(aspectDao.streamAspects("dataHubPolicy", "dataHubPolicyInfo"))
        .thenAnswer(invocation -> List.of(rows).stream());
  }

  private static RetiredTombstoneRun run(boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT, "run-1", OLD_THING, reportOnly, Map.of(), () -> true);
  }

  private static EntityAspect row(String urn, DataHubPolicyInfo policy) {
    return EntityAspect.builder()
        .urn(urn)
        .aspect("dataHubPolicyInfo")
        .version(0)
        .metadata(RecordUtils.toJsonString(policy))
        .build();
  }

  private static DataHubPolicyInfo policy(String state, DataHubResourceFilter resources) {
    DataHubPolicyInfo policy =
        new DataHubPolicyInfo()
            .setDisplayName("policy")
            .setDescription("")
            .setType("METADATA")
            .setState(state)
            .setPrivileges(new StringArray("EDIT_ENTITY"))
            .setActors(
                new DataHubActorFilter()
                    .setUsers(
                        new com.linkedin.common.UrnArray(UrnUtils.getUrn("urn:li:corpuser:a"))));
    if (resources != null) {
      policy.setResources(resources);
    }
    return policy;
  }

  private static DataHubResourceFilter resources() {
    return new DataHubResourceFilter();
  }

  private static PolicyMatchFilter filter(PolicyMatchCriterion... criteria) {
    return new PolicyMatchFilter().setCriteria(new PolicyMatchCriterionArray(List.of(criteria)));
  }

  private static PolicyMatchCriterion criterion(
      String field, PolicyMatchCondition condition, String... values) {
    return new PolicyMatchCriterion()
        .setField(field)
        .setCondition(condition)
        .setValues(new StringArray(List.of(values)));
  }

  /** A structured property criterion: no plain values, the property's values to match. */
  private static PolicyMatchCriterion propertyCriterion(String... propertyValues) {
    return criterion("STRUCTURED_PROPERTY", PolicyMatchCondition.EQUALS)
        .setStructuredPropertyValues(
            new StructuredPropertyCriterionValueArray(
                List.of(
                    new StructuredPropertyCriterionValue()
                        .setPropertyUrn(UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.owner"))
                        .setValues(new StringArray(List.of(propertyValues))))));
  }
}
