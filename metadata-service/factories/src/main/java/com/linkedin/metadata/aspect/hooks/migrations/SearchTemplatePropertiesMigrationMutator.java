package com.linkedin.metadata.aspect.hooks.migrations;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;

import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateStamps;
import com.linkedin.search.template.SearchTemplateProperties;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.stereotype.Component;

/**
 * v5 → v6 migration: fills {@code referencedTemplates} from the template's own references, which a
 * delete, or a change to PERSONAL, reads from the index to find what still uses a template. Every
 * write recomputes the field, so only templates stored before v6 need it. Always returns a copy so
 * the schema version is bumped to v6 even when the template references nothing.
 */
@Component
public class SearchTemplatePropertiesMigrationMutator extends AspectMigrationMutator {

  @Nonnull
  @Override
  public String getAspectName() {
    return SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
  }

  @Override
  public long getSourceVersion() {
    return 5L;
  }

  @Override
  public long getTargetVersion() {
    return 6L;
  }

  @Nullable
  @Override
  protected RecordTemplate transform(
      @Nonnull RecordTemplate sourceAspect, @Nonnull RetrieverContext context) {
    try {
      SearchTemplateProperties copy = new SearchTemplateProperties(sourceAspect.data()).copy();
      SearchTemplateStamps.stampReferences(copy);
      return copy;
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(
          "Failed to copy SearchTemplateProperties aspect for migration", e);
    }
  }
}
