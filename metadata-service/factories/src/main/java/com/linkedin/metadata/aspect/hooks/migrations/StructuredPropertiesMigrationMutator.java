package com.linkedin.metadata.aspect.hooks.migrations;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.AttributedPropertyValuesArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.stereotype.Component;

/**
 * v1 → v2 migration: backfills each entry's {@code attributedValues} from its values and
 * attribution when absent. Always returns a copy so the schema version is bumped to v2.
 */
@Component
public class StructuredPropertiesMigrationMutator extends AspectMigrationMutator {

  @Nonnull
  @Override
  public String getAspectName() {
    return STRUCTURED_PROPERTIES_ASPECT_NAME;
  }

  @Override
  public long getSourceVersion() {
    return 1L;
  }

  @Override
  public long getTargetVersion() {
    return 2L;
  }

  @Nullable
  @Override
  protected RecordTemplate transform(
      @Nonnull RecordTemplate sourceAspect, @Nonnull RetrieverContext context) {
    try {
      StructuredProperties copy = new StructuredProperties(sourceAspect.data()).copy();
      if (copy.hasProperties()) {
        for (StructuredPropertyValueAssignment entry : copy.getProperties()) {
          if (!entry.hasAttributedValues()) {
            entry.setAttributedValues(
                new AttributedPropertyValuesArray(
                    StructuredPropertyUtils.getAttributedValues(entry)));
          }
        }
      }
      return copy;
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException("Failed to copy StructuredProperties for migration", e);
    }
  }
}
