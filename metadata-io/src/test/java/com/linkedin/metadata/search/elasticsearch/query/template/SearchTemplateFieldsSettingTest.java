package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.search.template.SearchTemplateProperties;
import java.util.List;
import org.testng.annotations.Test;

/**
 * The mapping setting for {@code display_name} and {@code user_defined_1} decides whether a
 * template that reads them can be written.
 */
public class SearchTemplateFieldsSettingTest extends SearchTemplateFixture {

  @Test
  public void testATemplateThatReadsTheTemplateFieldsIsWrittenOnlyWhenTheMappingHasThem() {
    SearchTemplateProperties template =
        body(
            "Names",
            "{ \"bool\": { \"should\": [ { \"term\": { \"display_name.lowercase\": { \"value\":"
                + " \"{{normalizedKeyword}}\" } } }, { \"match\": { \"user_defined_1.text\":"
                + " \"{{unquoted}}\" } } ] } }",
            null);
    ChangeMCP write =
        item(UrnUtils.getUrn("urn:li:searchTemplate:names"), USER, ChangeType.UPSERT, template);

    List<AspectValidationException> rejected =
        validate(templateValidator(), retrieverContext(), write);
    assertEquals(rejected.size(), 1);
    assertTrue(
        rejected
            .get(0)
            .getMessage()
            .contains("ELASTICSEARCH_ENTITY_INDEX_V3_TEMPLATE_FIELDS_ENABLED"));

    assertTrue(
        validate(templateValidator().setTemplateFieldsEnabled(true), retrieverContext(), write)
            .isEmpty());
  }
}
