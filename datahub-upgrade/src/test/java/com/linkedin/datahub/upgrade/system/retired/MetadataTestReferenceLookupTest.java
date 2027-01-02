package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.row;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.run;
import static com.linkedin.datahub.upgrade.system.retired.StoredFilterTestSupport.stored;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;

import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.test.TestDefinition;
import com.linkedin.test.TestDefinitionType;
import com.linkedin.test.TestInfo;
import java.util.List;
import org.testng.annotations.Test;

public class MetadataTestReferenceLookupTest {

  private static final String TEST = "urn:li:test:t1";

  private final AspectDao aspectDao = mock(AspectDao.class);

  @Test
  public void testFindsTheTypeInTheTargetTypesConditionsAndRules() {
    stored(
        aspectDao,
        "test",
        "testInfo",
        row(
            TEST,
            "testInfo",
            test(
                """
                {"on": {"types": ["dataset", "OLD_THING"],
                        "conditions": {"or": [
                          {"property": "entityType", "operator": "equals", "values": ["oldThing"]}]}},
                 "rules": {"not": [
                   {"property": "container.urn", "operator": "equals",
                    "values": ["urn:li:oldThing:a"]}]}}
                """)),
        row(
            "urn:li:test:t2",
            "testInfo",
            test(
                """
                {"on": {"types": ["dataset"]},
                 "rules": [{"property": "editableDatasetProperties.description",
                            "operator": "contains", "values": ["oldThing"]}]}
                """)));

    RetiredReferenceFindings findings = new MetadataTestReferenceLookup(aspectDao).find(run());

    assertEquals(
        findings.samples().stream().map(RetiredReferenceFindings.Sample::field).toList(),
        List.of(
            "testInfo.definition.json.on.types: OLD_THING",
            "testInfo.definition.json.on.conditions.or[0]: entityType equals oldThing",
            "testInfo.definition.json.rules.not[0]: container.urn equals urn:li:oldThing:a"));
    assertEquals(findings.found(), 3);
  }

  @Test
  public void testADefinitionThatIsNotJsonCountsAsFailed() {
    stored(aspectDao, "test", "testInfo", row(TEST, "testInfo", test("{not json")));

    RetiredReferenceFindings findings = new MetadataTestReferenceLookup(aspectDao).find(run());

    assertEquals(findings.failed(), 1);
  }

  private static TestInfo test(String json) {
    TestDefinition definition = new TestDefinition().setType(TestDefinitionType.JSON).setJson(json);
    return new TestInfo().setName("test").setCategory("Governance").setDefinition(definition);
  }
}
