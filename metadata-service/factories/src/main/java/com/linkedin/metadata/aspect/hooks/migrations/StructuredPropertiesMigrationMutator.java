package com.linkedin.metadata.aspect.hooks.migrations;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.AttributedPropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.util.Pair;
import java.util.Collection;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.stereotype.Component;

/**
 * v2 → v3 migration: backfills each entry's {@code allAttributedValues} when absent, one item per
 * value, carrying the entry's attribution when that has a source. Always returns a copy so the
 * schema version is bumped to v3. Older rows are covered too: the chain advances a v1 row to v2,
 * which only added the field.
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
    return 2L;
  }

  @Override
  public long getTargetVersion() {
    return 3L;
  }

  @Override
  public boolean migratesWithEmptyPatch() {
    return true;
  }

  /**
   * Leaves a write without the list as it is. A list made from it would hold only the values it
   * sends, and {@code StructuredPropertiesSyncMutator}, which adds the list to every write, would
   * take that for a request to drop those of other sources.
   */
  @Override
  protected Stream<Pair<ChangeMCP, Boolean>> writeMutation(
      @Nonnull Collection<ChangeMCP> changeMCPS, @Nonnull RetrieverContext retrieverContext) {
    return changeMCPS.stream().map(item -> Pair.of(item, false));
  }

  @Nullable
  @Override
  protected RecordTemplate transform(
      @Nonnull RecordTemplate sourceAspect, @Nonnull RetrieverContext context) {
    try {
      StructuredProperties copy = new StructuredProperties(sourceAspect.data()).copy();
      if (copy.hasProperties()) {
        for (StructuredPropertyValueAssignment entry : copy.getProperties()) {
          if (!entry.hasAllAttributedValues()) {
            entry.setAllAttributedValues(
                new AttributedPropertyValueArray(
                    StructuredPropertyUtils.getAllAttributedValues(entry)));
          }
        }
      }
      return copy;
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException("Failed to copy StructuredProperties for migration", e);
    }
  }
}
