package com.linkedin.metadata.utils;

import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.NamedDataSchema;
import com.linkedin.data.schema.validator.ValidatorContext;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import javax.annotation.Nonnull;

/**
 * Validates the urns of an aspect being written as {@link EntityRegistryUrnValidator} does, except
 * urns of entity types the registry retired: the write keeps the ones the stored aspect already
 * holds, and a pre-commit validator rejects any other. Every other urn, including one of a type the
 * registry never had, is rejected as before.
 *
 * <p>Use it only for aspects whose writes run the pre-commit validators. Timeseries aspects don't.
 */
public class RetiredTypeDeferringUrnValidator extends EntityRegistryUrnValidator {

  private final RetiredNames retiredNames;
  private final boolean anyEntityTypeRetired;

  public RetiredTypeDeferringUrnValidator(@Nonnull final EntityRegistry entityRegistry) {
    super(entityRegistry);
    this.retiredNames = entityRegistry.getRetiredNames();
    this.anyEntityTypeRetired = !retiredNames.getEntities().isEmpty();
  }

  @Override
  protected void validateUrnField(final ValidatorContext context) {
    if (anyEntityTypeRetired && isUrnOfRetiredType(context)) {
      return;
    }
    super.validateUrnField(context);
  }

  private boolean isUrnOfRetiredType(@Nonnull final ValidatorContext context) {
    final DataSchema schema = context.dataElement().getSchema();
    if (!DataSchema.Type.TYPEREF.equals(schema.getType())
        || !((NamedDataSchema) schema).getName().endsWith("Urn")
        || !(context.dataElement().getValue() instanceof String urn)) {
      return false;
    }
    // A malformed urn has no entity type and is rejected by the validation it is passed to.
    final String entityType = RegistryKnowledge.entityTypeOf(urn);
    return entityType != null && retiredNames.isRetired(entityType);
  }
}
