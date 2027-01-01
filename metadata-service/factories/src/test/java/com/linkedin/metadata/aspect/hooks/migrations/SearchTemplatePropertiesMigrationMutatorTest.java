package com.linkedin.metadata.aspect.hooks.migrations;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.search.template.SearchTemplateProperties;
import java.util.List;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class SearchTemplatePropertiesMigrationMutatorTest {
  private static final Urn PARENT = UrnUtils.getUrn("urn:li:searchTemplate:fulltext");

  private final SearchTemplatePropertiesMigrationMutator mutator =
      new SearchTemplatePropertiesMigrationMutator();

  @Test
  public void testAStoredTemplateGainsTheTemplatesItReferences() {
    SearchTemplateProperties stored = new SearchTemplateProperties().setName("Child");
    stored.setParent(PARENT);

    SearchTemplateProperties migrated =
        new SearchTemplateProperties(
            mutator.transform(stored, Mockito.mock(RetrieverContext.class)).data());

    assertEquals(List.copyOf(migrated.getReferencedTemplates()), List.of(PARENT));
    assertFalse(stored.hasReferencedTemplates());
  }

  @Test
  public void testATemplateThatReferencesNothingIsStillMigrated() {
    SearchTemplateProperties stored = new SearchTemplateProperties().setName("Root");

    var migrated = mutator.transform(stored, Mockito.mock(RetrieverContext.class));

    // A copy, so the schema version is bumped even though nothing is filled in
    assertNotSame(migrated, stored);
    assertFalse(new SearchTemplateProperties(migrated.data()).hasReferencedTemplates());
  }
}
