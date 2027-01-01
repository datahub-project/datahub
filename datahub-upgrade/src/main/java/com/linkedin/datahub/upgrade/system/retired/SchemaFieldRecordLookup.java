package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Schema fields of entities of the type, {@code urn:li:schemaField:(urn:li:<type>:...,<path>)},
 * found by the start of their urn. A schema field is about its parent, the first part of its key,
 * so the urn alone decides. A schema field's own edges, such as {@code BusinessAttributeOf}, are
 * references to other types, not this lookup's.
 *
 * <p>The entity service refuses a urn that holds one of a type the registry no longer has, so these
 * are deleted with a {@link RetiredRecordStoreDeleter}.
 */
public class SchemaFieldRecordLookup extends RetiredRecordLookup {

  static final String ID = "schemaFields";
  static final String FIELD = "schemaFieldKey.parent";

  public SchemaFieldRecordLookup(
      @Nonnull final SearchService searchService, @Nonnull final RetiredRecordDeleter deleter) {
    super(searchService, null, deleter, null, Constants.SCHEMA_FIELD_ENTITY_NAME, null, null);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "schema fields of entities of the type";
  }

  @Nonnull
  @Override
  public Set<String> decidedRelationships() {
    return Set.of();
  }

  @Nonnull
  @Override
  Filter filter(@Nonnull final String entityType) {
    return newFilter(buildCriterion("urn", Condition.START_WITH, schemaFieldUrnPrefix(entityType)));
  }

  @Nonnull
  @Override
  List<Subject> subjects(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn record,
      @Nullable final RecordTemplate aspect,
      @Nonnull final String entityType) {
    if (record.getEntityKey().getParts().isEmpty()) {
      return List.of();
    }
    return List.of(urnSubject(FIELD, record.getEntityKey().get(0), entityType));
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("schemaFieldKey", "/parent"));
  }
}
