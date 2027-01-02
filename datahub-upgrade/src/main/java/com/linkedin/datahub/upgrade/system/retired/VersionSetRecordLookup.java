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
 * Version sets of entities of the type, {@code urn:li:versionSet:(<id>,<type>)}, found by the end
 * of their urn. The key's entity type says which type a version set versions, so the urn alone
 * decides.
 */
public class VersionSetRecordLookup extends RetiredRecordLookup {

  static final String ID = "versionSets";
  static final String FIELD = Constants.VERSION_SET_KEY_ASPECT_NAME + ".entityType";

  public VersionSetRecordLookup(
      @Nonnull final SearchService searchService, @Nonnull final RetiredRecordDeleter deleter) {
    super(searchService, null, deleter, null, Constants.VERSION_SET_ENTITY_NAME, null, null);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "version sets of the type (versionSetKey.entityType)";
  }

  @Nonnull
  @Override
  public Set<String> decidedRelationships() {
    return Set.of();
  }

  @Nonnull
  @Override
  Filter filter(@Nonnull final String entityType) {
    return newFilter(buildCriterion("urn", Condition.END_WITH, "," + entityType + ")"));
  }

  @Nonnull
  @Override
  List<Subject> subjects(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn record,
      @Nullable final RecordTemplate aspect,
      @Nonnull final String entityType) {
    // The entity type is the key's last part, as in VersionSetKey(id, entityType).
    final List<String> parts = record.getEntityKey().getParts();
    if (parts.size() < 2) {
      return List.of();
    }
    final String keyType = parts.get(parts.size() - 1);
    return List.of(new Subject(FIELD, keyType, keyType.equals(entityType)));
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("versionSetKey", "/entityType"));
  }
}
