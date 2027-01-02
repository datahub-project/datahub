package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.assertion.AssertionInfo;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.GraphIndexSearch;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.extractor.FieldExtractor;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Assertions on entities of the type, found by their {@code entity} search field, which holds
 * {@code assertionInfo.entityUrn}. An assertion is about that entity and every entity its {@code
 * Asserts} fields name, such as a dataset assertion's dataset and columns, so one that also asserts
 * on an entity of another type is kept. Decides the {@code Asserts} edges.
 *
 * <p>Each is deleted as the product's assertion delete does: the assertion, then the references to
 * it.
 */
public class AssertionRecordLookup extends RetiredRecordLookup {

  static final String ID = "assertions";
  static final String SEARCH_FIELD = "entity";
  static final String ASSERTS = "Asserts";

  /**
   * @param graphIndexSearch reads the graph index for edges from records into the type; null when
   *     the graph isn't stored in Elasticsearch or OpenSearch
   */
  public AssertionRecordLookup(
      @Nonnull final SearchService searchService,
      @Nullable final GraphIndexSearch graphIndexSearch,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final RetiredRecordDeleter deleter) {
    super(
        searchService,
        graphIndexSearch,
        deleter,
        aspectDao,
        Constants.ASSERTION_ENTITY_NAME,
        Constants.ASSERTION_INFO_ASPECT_NAME,
        AssertionInfo.class);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "assertions on entities of the type (assertionInfo.entityUrn and its Asserts fields)";
  }

  @Nonnull
  @Override
  public Set<String> decidedRelationships() {
    return Set.of(ASSERTS);
  }

  @Nonnull
  @Override
  Filter filter(@Nonnull final String entityType) {
    return urnPrefixFilter(SEARCH_FIELD, entityType);
  }

  @Nonnull
  @Override
  List<Subject> subjects(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn record,
      @Nullable final RecordTemplate aspect,
      @Nonnull final String entityType) {
    Objects.requireNonNull(aspect);
    final List<Subject> subjects =
        new ArrayList<>(
            urnSubjects(
                Constants.ASSERTION_INFO_ASPECT_NAME + ".entityUrn",
                strings(aspect, "entityUrn"),
                entityType));
    final AspectSpec spec =
        opContext
            .getEntityRegistry()
            .getEntitySpec(Constants.ASSERTION_ENTITY_NAME)
            .getAspectSpec(Constants.ASSERTION_INFO_ASPECT_NAME);
    final List<RelationshipFieldSpec> asserts =
        spec.getRelationshipFieldSpecs().stream()
            .filter(field -> ASSERTS.equals(field.getRelationshipName()))
            .toList();
    for (Map.Entry<RelationshipFieldSpec, List<Object>> values :
        FieldExtractor.extractFields(aspect, asserts).entrySet()) {
      final String field =
          Constants.ASSERTION_INFO_ASPECT_NAME
              + "."
              + RelationshipFields.dotted(values.getKey().getPath());
      for (Object value : values.getValue()) {
        subjects.add(urnSubject(field, String.valueOf(value), entityType));
      }
    }
    return subjects;
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("assertionInfo", "/entityUrn"));
  }
}
