package com.linkedin.metadata.search.elasticsearch.index.entity.v3;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.semantic.profile.SemanticVectorGate;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.service.RetryableIndexingException;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.r2.RemoteInvocationException;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/** Projects transformed searchable aspect fields into the consolidated V3 entity document. */
@Slf4j
public class V3SearchDocumentProjector {

  public static final String URN_FIELD = MappingConstants.URN_FIELD;
  public static final String ENTITY_TYPE_FIELD = MappingConstants.ENTITY_TYPE_FIELD;
  public static final String EMBEDDINGS_FIELD = "embeddings";
  public static final String SYSTEM_METADATA_FIELD = "_systemMetadata";
  public static final String REMOVED_FIELD = "removed";
  public static final String TOMBSTONE_FIELD = MappingConstants.TOMBSTONE_FIELD;

  /**
   * Aspect JSON stored in {@code _source} and not indexed. This is the same serialization written
   * to SQL. A string, so a partial document update replaces it.
   */
  public static final String ASPECT_JSON_FIELD = "_aspectJson";

  private static final String SEMANTIC_CONTENT_ASPECT_NAME = "semanticContent";

  private final SearchDocumentTransformer searchDocumentTransformer;
  private final boolean vectorProjectionEnabled;
  private final SemanticVectorGate vectorGate;

  // A systemic dimension mismatch fails validation for every document, so an unbounded per-doc log
  // floods the logs. Log each rejected model once and rely on the vectorModelDropped metric for
  // ongoing volume. Bounded by the (small) number of configured models.
  private final Set<String> loggedInvalidModels = ConcurrentHashMap.newKeySet();

  public V3SearchDocumentProjector(
      @Nonnull final SearchDocumentTransformer searchDocumentTransformer) {
    this(searchDocumentTransformer, false, SemanticVectorGate.from(null));
  }

  public V3SearchDocumentProjector(
      @Nonnull final SearchDocumentTransformer searchDocumentTransformer,
      final boolean vectorProjectionEnabled) {
    this(searchDocumentTransformer, vectorProjectionEnabled, SemanticVectorGate.from(null));
  }

  public V3SearchDocumentProjector(
      @Nonnull final SearchDocumentTransformer searchDocumentTransformer,
      final boolean vectorProjectionEnabled,
      @Nonnull final SemanticVectorGate vectorGate) {
    this.searchDocumentTransformer = searchDocumentTransformer;
    this.vectorProjectionEnabled = vectorProjectionEnabled;
    this.vectorGate = vectorGate;
  }

  public ObjectNode newEntityDocument(
      @Nonnull final Urn urn, @Nonnull final EntitySpec entitySpec) {
    return newEntityDocument(urn, entitySpec, null);
  }

  public ObjectNode newEntityDocument(
      @Nonnull final Urn urn,
      @Nonnull final EntitySpec entitySpec,
      @Nullable final EntityRegistry entityRegistry) {
    final ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put(URN_FIELD, urn.toString());
    document.put(ENTITY_TYPE_FIELD, entitySpec.getName());
    if (entityRegistry != null) {
      putParsedUrnName(document, urn, entityRegistry);
    }
    return document;
  }

  public ObjectNode newTombstoneDocument(
      @Nonnull final Urn urn, @Nonnull final EntitySpec entitySpec) {
    final ObjectNode document = newEntityDocument(urn, entitySpec);
    document.put(REMOVED_FIELD, true);
    document.put(TOMBSTONE_FIELD, true);
    return document;
  }

  public Optional<ProjectedAspect> projectAspect(
      @Nonnull final OperationContext opContext, @Nonnull final MCLItem event) {
    return projectAspect(opContext, event, event.getPreviousRecordTemplate());
  }

  public Optional<ProjectedAspect> projectAspect(
      @Nonnull final OperationContext opContext,
      @Nonnull final MCLItem event,
      @Nullable final RecordTemplate previousAspect) {
    return projectAspect(opContext, event, previousAspect, false);
  }

  /**
   * @param diffEmbeddingProfiles a live merge sends only the embedding fields that changed. A
   *     rebuild replaces the document, so it keeps every profile.
   */
  public Optional<ProjectedAspect> projectAspect(
      @Nonnull final OperationContext opContext,
      @Nonnull final MCLItem event,
      @Nullable final RecordTemplate previousAspect,
      final boolean diffEmbeddingProfiles) {
    final Urn urn = event.getUrn();
    final AspectSpec aspectSpec = event.getAspectSpec();

    final Optional<ObjectNode> searchDocument =
        transformCurrentAspect(opContext, event, aspectSpec);
    if (searchDocument.isEmpty()) {
      return Optional.empty();
    }

    final Optional<ObjectNode> previousSearchDocument =
        transformPreviousAspect(opContext, urn, aspectSpec, previousAspect, event);
    if (STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName())) {
      searchDocument.ifPresent(
          document ->
              StructuredPropertyUrnIdentity.project(
                  opContext, document, event.getRecordTemplate()));
      if (previousAspect != null) {
        previousSearchDocument.ifPresent(
            document -> StructuredPropertyUrnIdentity.project(opContext, document, previousAspect));
      }
    }
    final ObjectNode projectedFields =
        SearchDocumentTransformer.handleRemoveFields(
            searchDocument.get().deepCopy(), previousSearchDocument.orElse(null));
    omitV3ExcludedFields(aspectSpec, projectedFields);
    storeAspectJson(event, aspectSpec, projectedFields);
    final Set<String> sharedHasValues = placeSharedHasValues(aspectSpec, projectedFields);
    final EntityRegistry entityRegistry = opContext.getEntityRegistry();
    // The shared mapping and the query keep a source root when any searchable entity keeps it.
    // Omitting from this entity's index group alone would null id or title on documents whose
    // exact clause still reads that root.
    final List<EntitySpec> searchableEntities =
        V3SearchFields.searchableEntitySpecs(entityRegistry);
    final ParsedUrnNames parsedUrnNames =
        parsedUrnNames(entityRegistry, aspectSpec, projectedFields, searchableEntities);
    final Map<String, ArrayNode> fieldPathLeaves = fieldPathLeafNames(aspectSpec, projectedFields);

    final ProjectedAspect projected =
        buildProjectedAspect(
            aspectSpec,
            projectedFields,
            event.getSystemMetadata(),
            STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName()),
            event.getEntitySpec(),
            sharedHasValues,
            parsedUrnNames,
            fieldPathLeaves,
            event.getUrn(),
            opContext,
            diffEmbeddingProfiles ? previousSearchDocument.orElse(null) : null,
            diffEmbeddingProfiles);
    if (!STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName())) {
      for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
        final String fieldName = fieldSpec.getSearchableAnnotation().resolvedForV3().getFieldName();
        if (V3SearchFields.omitsSourceRoot(fieldName, searchableEntities)) {
          projected.rootFields().putNull(fieldName);
        }
      }
    }
    if (diffEmbeddingProfiles
        && previousSearchDocument.isEmpty()
        && ChangeType.RESTATE.equals(event.getChangeType())
        && SEMANTIC_CONTENT_ASPECT_NAME.equals(aspectSpec.getName())) {
      // A restate with no stored document rebuilds the profile set. Only a type the gate accepts
      // has configured profiles to clear.
      if (vectorGate.isEntityEligible(event.getEntitySpec())) {
        nullAbsentConfiguredEmbeddingModels(projected.rootFields());
      }
    }
    return Optional.of(projected);
  }

  public Optional<ProjectedAspect> projectSystemAspect(
      @Nonnull final OperationContext opContext, @Nonnull final SystemAspect systemAspect) {
    final RecordTemplate recordTemplate = systemAspect.getRecordTemplate();
    final AspectSpec aspectSpec = systemAspect.getAspectSpec();
    if (aspectSpec == null) {
      throw new IllegalStateException(
          "Cannot project latest V3 aspect without an aspect specification");
    }
    if (recordTemplate == null) {
      throw new IllegalStateException("Cannot project latest V3 aspect without an aspect record");
    }

    try {
      SearchDocumentTransformer.beginV3Projection();
      final AuditStamp auditStamp = systemAspect.getAuditStamp();
      return searchDocumentTransformer
          .transformAspect(
              opContext, systemAspect.getUrn(), recordTemplate, aspectSpec, false, auditStamp)
          .map(
              objectNode ->
                  auditStamp == null
                      ? objectNode
                      : SearchDocumentTransformer.withSystemCreated(
                          objectNode,
                          ChangeType.CREATE,
                          systemAspect.getEntitySpec(),
                          aspectSpec,
                          auditStamp))
          .map(
              objectNode ->
                  buildStoredProjectedAspect(
                      systemAspect.getUrn(),
                      systemAspect.getEntitySpec(),
                      aspectSpec,
                      recordTemplate,
                      objectNode,
                      systemAspect.getSystemMetadata(),
                      opContext));
    } catch (Exception e) {
      throw propagate(
          "Failed to transform latest V3 aspect "
              + aspectSpec.getName()
              + " for "
              + systemAspect.getUrn(),
          e);
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }
  }

  public Optional<ProjectedAspect> projectStoredAspect(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final EntitySpec entitySpec,
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final RecordTemplate recordTemplate,
      @Nullable final SystemMetadata systemMetadata) {
    try {
      SearchDocumentTransformer.beginV3Projection();
      return searchDocumentTransformer
          .transformAspect(opContext, urn, recordTemplate, aspectSpec, false, null)
          .map(
              objectNode ->
                  buildStoredProjectedAspect(
                      urn,
                      entitySpec,
                      aspectSpec,
                      recordTemplate,
                      objectNode,
                      systemMetadata,
                      opContext));
    } catch (Exception e) {
      throw propagate(
          "Failed to transform latest V3 aspect " + aspectSpec.getName() + " for " + urn, e);
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }
  }

  private ProjectedAspect buildStoredProjectedAspect(
      @Nonnull final Urn urn,
      @Nonnull final EntitySpec entitySpec,
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final RecordTemplate recordTemplate,
      @Nonnull final ObjectNode projectedFields,
      @Nullable final SystemMetadata systemMetadata,
      @Nonnull final OperationContext opContext) {
    if (STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName())) {
      StructuredPropertyUrnIdentity.project(opContext, projectedFields, recordTemplate);
    }
    omitV3ExcludedFields(aspectSpec, projectedFields);
    // A rebuild replaces the document. Aspects that keep their body in search, such as
    // searchTemplateProperties, are read back from this field, so the stored path writes the same
    // JSON the live path writes.
    storeAspectJson(aspectSpec, recordTemplate, projectedFields);
    final Set<String> sharedHasValues = placeSharedHasValues(aspectSpec, projectedFields);
    final EntityRegistry entityRegistry = opContext.getEntityRegistry();
    final List<EntitySpec> indexGroup =
        V3SearchFields.indexGroupSpecs(entityRegistry, List.of(entitySpec));
    final ParsedUrnNames parsedUrnNames =
        parsedUrnNames(entityRegistry, aspectSpec, projectedFields, indexGroup);
    final Map<String, ArrayNode> fieldPathLeaves = fieldPathLeafNames(aspectSpec, projectedFields);
    return buildProjectedAspect(
        aspectSpec,
        projectedFields,
        systemMetadata,
        STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName()),
        entitySpec,
        sharedHasValues,
        parsedUrnNames,
        fieldPathLeaves,
        urn,
        opContext,
        null,
        false);
  }

  public void applyProjection(
      @Nonnull final ObjectNode document, @Nonnull final ProjectedAspect projectedAspect) {
    copyFields(projectedAspect.rootFields(), document);
    if (projectedAspect.rootOnly()) {
      // Searchable values stay at the root. Parsed-name keywords still live under the aspect so
      // copy_to can rebuild a label after another aspect is updated.
      final ObjectNode sources = JsonNodeFactory.instance.objectNode();
      projectedAspect
          .aspectFields()
          .fieldNames()
          .forEachRemaining(
              name -> {
                if (name.endsWith(V3SearchFields.PARSED_URN_SUFFIX)) {
                  sources.set(name, projectedAspect.aspectFields().get(name).deepCopy());
                }
              });
      if (!sources.isEmpty()) {
        getOrCreateObject(document, MappingConstants.ASPECTS_FIELD_NAME)
            .set(projectedAspect.aspectName(), sources);
      }
      return;
    }

    final ObjectNode aspectsNode = getOrCreateObject(document, MappingConstants.ASPECTS_FIELD_NAME);
    aspectsNode.set(projectedAspect.aspectName(), projectedAspect.aspectFields().deepCopy());
  }

  private Optional<ObjectNode> transformCurrentAspect(
      @Nonnull final OperationContext opContext,
      @Nonnull final MCLItem event,
      @Nonnull final AspectSpec aspectSpec) {
    try {
      SearchDocumentTransformer.beginV3Projection();
      final boolean isDelete = ChangeType.DELETE.equals(event.getChangeType());
      Optional<ObjectNode> transformed =
          searchDocumentTransformer
              .transformAspect(
                  opContext,
                  event.getUrn(),
                  event.getRecordTemplate(),
                  aspectSpec,
                  isDelete,
                  event.getAuditStamp())
              .map(
                  objectNode ->
                      event.getAuditStamp() == null
                          ? objectNode
                          : SearchDocumentTransformer.withSystemCreated(
                              objectNode,
                              changeTypeForSystemCreated(event),
                              event.getEntitySpec(),
                              aspectSpec,
                              event.getAuditStamp()));
      return transformed;
    } catch (Exception e) {
      throw propagate(
          "Failed to transform V3 aspect " + aspectSpec.getName() + " for " + event.getUrn(), e);
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }
  }

  /**
   * A backfill restates what primary storage holds, so its key aspect carries the row's creation
   * time the way the upsert that created the entity did, and the document records it. A live
   * restate records nothing, as before.
   */
  private static ChangeType changeTypeForSystemCreated(@Nonnull final MCLItem event) {
    if (event.getChangeType() != ChangeType.RESTATE) {
      return event.getChangeType();
    }
    final MetadataChangeLog changeLog = event.getMetadataChangeLog();
    final boolean backfill =
        changeLog != null
            && changeLog.getHeaders() != null
            && changeLog.getHeaders().containsKey(BackfillHeaders.MODE_HEADER_NAME);
    return backfill ? ChangeType.UPSERT : ChangeType.RESTATE;
  }

  private Optional<ObjectNode> transformPreviousAspect(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final AspectSpec aspectSpec,
      @Nullable final RecordTemplate previousAspect,
      @Nonnull final MCLItem event) {
    if (previousAspect == null) {
      return Optional.empty();
    }
    try {
      SearchDocumentTransformer.beginV3Projection();
      Optional<ObjectNode> transformed =
          searchDocumentTransformer.transformAspect(
              opContext, urn, previousAspect, aspectSpec, false, event.getAuditStamp());
      return transformed;
    } catch (Exception e) {
      throw propagate(
          "Failed to transform previous V3 aspect " + aspectSpec.getName() + " for " + urn, e);
    } finally {
      SearchDocumentTransformer.endV3Projection();
    }
  }

  /**
   * A field with no searchLabel owns its has* boolean. The root keeps the true or false the
   * transformer wrote, so false still means the source was written and is now empty. The aspect
   * copy is dropped because the root is the only indexed value.
   */
  private static void omitDirectHasValuesFromAspect(
      @Nonnull final AspectSpec aspectSpec, @Nonnull final ObjectNode aspectFields) {
    for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
      V3SearchFields.directHasValuesName(fieldSpec.getSearchableAnnotation())
          .ifPresent(aspectFields::remove);
    }
  }

  private static void omitV3ExcludedFields(
      @Nonnull final AspectSpec aspectSpec, @Nonnull final ObjectNode projectedFields) {
    final Set<String> v3HasValues = new HashSet<>();
    final Set<String> v2OnlyHasValues = new HashSet<>();
    for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
      final SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
      if (!annotation.isV3Searchable()) {
        projectedFields.remove(annotation.getFieldName());
        annotation.getHasValuesFieldName().ifPresent(projectedFields::remove);
        annotation.getNumValuesFieldName().ifPresent(projectedFields::remove);
      }
      final SearchableAnnotation resolved = annotation.resolvedForV3();
      if (!resolved.isIncludeSystemModifiedAt()) {
        ESUtils.getSystemModifiedAtFieldName(fieldSpec).ifPresent(projectedFields::remove);
      }
      if (annotation.isV3Searchable()) {
        resolved.getHasValuesFieldName().ifPresent(v3HasValues::add);
        if (!annotation.isV3HasValues()) {
          annotation.getHasValuesFieldName().ifPresent(v2OnlyHasValues::add);
        }
      }
    }
    // v3.hasValues false: the transformer still writes the V2 boolean, which V3 must not index.
    v2OnlyHasValues.removeAll(v3HasValues);
    v2OnlyHasValues.forEach(projectedFields::remove);
  }

  /**
   * A shared-label hasValues boolean is written under the aspect, at the declared name, only when a
   * source in this aspect is populated. {@code copy_to} sends that true to the degree's root name
   * ({@code hasDescription} or {@code hasDescription_1}) and to {@code v3.hasValuesFieldName} when
   * that additional boolean is set. Those names are cleared on the root so a column value is not
   * indexed as the entity's own boolean. The additional name is not stored under the aspect.
   */
  @Nonnull
  private static Set<String> placeSharedHasValues(
      @Nonnull final AspectSpec aspectSpec, @Nonnull final ObjectNode projectedFields) {
    final Set<String> names = new LinkedHashSet<>();
    final Set<String> populated = new LinkedHashSet<>();
    final Set<String> normalized = new LinkedHashSet<>();
    for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
      final SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
      final SearchableAnnotation resolved = annotation.resolvedForV3();
      if (!resolved.isV3Searchable()) {
        continue;
      }
      final Optional<String> label = resolved.indexedFieldName();
      if (label.isEmpty()) {
        continue;
      }
      Optional<String> declared = resolved.getHasValuesFieldName();
      Optional<String> shared = SearchableAnnotation.sharedHasValuesName(resolved);
      if (declared != null && declared.isPresent()) {
        names.add(declared.get());
        if (sourcePopulated(annotation, projectedFields)) {
          populated.add(declared.get());
        }
        shared
            .filter(name -> !name.equals(declared.get()) && !names.contains(name))
            .ifPresent(normalized::add);
      } else if (shared.isPresent()) {
        names.add(shared.get());
        if (sourcePopulated(annotation, projectedFields)) {
          populated.add(shared.get());
        }
      }
    }
    for (String name : names) {
      if (populated.contains(name)) {
        projectedFields.put(name, true);
      } else {
        projectedFields.remove(name);
      }
    }
    // The normalized boolean is a copy_to target. Clear a previous root true and do not store it
    // under the aspect.
    for (String name : normalized) {
      projectedFields.remove(name);
    }
    names.addAll(normalized);
    return names;
  }

  /**
   * Parsed name of each URN field on this aspect. The document's own URN is not included. An empty
   * array clears a name the field no longer contributes. Fields whose parsed name occupies the root
   * label are listed in {@link ParsedUrnNames#rootFields()}.
   */
  @Nonnull
  private static ParsedUrnNames parsedUrnNames(
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final ObjectNode projectedFields,
      @Nonnull final List<EntitySpec> searchableEntities) {
    final Map<String, ArrayNode> names = new LinkedHashMap<>();
    final Set<String> rootFields = new LinkedHashSet<>();
    for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
      if (!V3SearchFields.keepsAspectParsedName(fieldSpec, searchableEntities)) {
        continue;
      }
      final SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation().resolvedForV3();
      final Set<String> found = new LinkedHashSet<>();
      collectUrnText(projectedFields.get(annotation.getFieldName()), entityRegistry, found);
      names.put(V3SearchFields.parsedUrnField(annotation.getFieldName()), arrayOf(found));
      if (V3SearchFields.clearsRootForUrnLabel(fieldSpec, searchableEntities)) {
        rootFields.add(annotation.getFieldName());
      }
    }
    return new ParsedUrnNames(names, rootFields);
  }

  /**
   * Deduplicated leaf segments for each {@code v3.leafSearchLabel} field on this aspect. Written
   * only under {@code _aspects} so {@code copy_to} populates {@code <leafSearchLabel>_<degree>}
   * without storing it at the root. An empty array clears stale leaf values on updates and deletes.
   */
  @Nonnull
  private static Map<String, ArrayNode> fieldPathLeafNames(
      @Nonnull final AspectSpec aspectSpec, @Nonnull final ObjectNode projectedFields) {
    final Map<String, ArrayNode> leavesByField = new LinkedHashMap<>();
    for (SearchableFieldSpec fieldSpec : aspectSpec.getSearchableFieldSpecs()) {
      if (!V3SearchFields.isFieldPathLeafSource(fieldSpec)) {
        continue;
      }
      final SearchableAnnotation resolved = fieldSpec.getSearchableAnnotation().resolvedForV3();
      final Set<String> leaves = new LinkedHashSet<>();
      collectFieldPathLeaves(projectedFields.get(resolved.getFieldName()), leaves);
      leavesByField.put(
          V3SearchFields.fieldPathLeafField(resolved.getFieldName()), arrayOf(leaves));
    }
    return leavesByField;
  }

  private static void collectFieldPathLeaves(
      @Nullable final JsonNode value, @Nonnull final Set<String> leaves) {
    if (value == null || value.isNull()) {
      return;
    }
    if (value.isArray()) {
      value.forEach(item -> collectFieldPathLeaves(item, leaves));
      return;
    }
    if (value.isTextual()) {
      final String cleanPath = value.asText();
      if (!cleanPath.isEmpty()) {
        final String leaf = V3SearchFields.extractFieldPathLeaf(cleanPath);
        if (!leaf.isEmpty()) {
          leaves.add(leaf);
        }
      }
    }
  }

  @Nonnull
  private static ArrayNode arrayOf(@Nonnull final Set<String> values) {
    final ArrayNode array = JsonNodeFactory.instance.arrayNode();
    values.forEach(array::add);
    return array;
  }

  private static void collectUrnText(
      @Nullable final JsonNode value,
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final Set<String> identities) {
    if (value == null || value.isNull()) {
      return;
    }
    if (value.isArray()) {
      value.forEach(item -> collectUrnText(item, entityRegistry, identities));
      return;
    }
    if (value.isObject()) {
      collectUrnText(value.get("urn"), entityRegistry, identities);
      return;
    }
    if (!value.isTextual() || !value.asText().startsWith("urn:")) {
      return;
    }
    try {
      final String identity =
          UrnSearchIdentity.identity(Urn.createFromString(value.asText()), entityRegistry);
      if (!identity.isEmpty()) {
        identities.add(identity);
      }
    } catch (URISyntaxException exception) {
      // A value that only looks like a URN stays exact and contributes no full-text identity.
    }
  }

  private static boolean sourcePopulated(
      @Nonnull final SearchableAnnotation annotation, @Nonnull final ObjectNode projectedFields) {
    final Optional<String> declared = annotation.getHasValuesFieldName();
    if (declared.isPresent()) {
      final JsonNode flag = projectedFields.get(declared.get());
      return flag != null && flag.isBoolean() && flag.booleanValue();
    }
    final JsonNode value = projectedFields.get(annotation.getFieldName());
    if (value == null || value.isNull()) {
      return false;
    }
    if (value.isBoolean()) {
      return value.booleanValue();
    }
    if (value.isTextual()) {
      return !value.asText().isEmpty();
    }
    return !value.isArray() || !value.isEmpty();
  }

  private static void storeAspectJson(
      @Nonnull final MCLItem event,
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final ObjectNode projectedFields) {
    storeAspectJson(
        aspectSpec,
        ChangeType.DELETE.equals(event.getChangeType()) ? null : event.getRecordTemplate(),
        projectedFields);
  }

  private static void storeAspectJson(
      @Nonnull final AspectSpec aspectSpec,
      @Nullable final RecordTemplate recordTemplate,
      @Nonnull final ObjectNode projectedFields) {
    if (aspectSpec.getAspectAnnotation() == null
        || !aspectSpec.getAspectAnnotation().isAspectJson()) {
      return;
    }
    if (recordTemplate == null) {
      projectedFields.putNull(ASPECT_JSON_FIELD);
      return;
    }
    projectedFields.put(ASPECT_JSON_FIELD, RecordUtils.toJsonString(recordTemplate));
  }

  /**
   * Aspect JSON from an {@code _aspects.<aspect>} object. A string is the stored value. An object
   * is accepted so a caller can still parse a value that was written as JSON.
   */
  @Nullable
  public static String aspectJson(@Nullable final JsonNode aspectNode) {
    if (aspectNode == null || aspectNode.isNull() || aspectNode.isMissingNode()) {
      return null;
    }
    JsonNode stored = aspectNode.get(ASPECT_JSON_FIELD);
    if (stored == null || stored.isNull() || stored.isMissingNode()) {
      return null;
    }
    return stored.isTextual() ? stored.asText() : stored.toString();
  }

  private ProjectedAspect buildProjectedAspect(
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final ObjectNode projectedFields,
      @Nullable final SystemMetadata systemMetadata,
      final boolean rootOnly,
      @Nonnull final EntitySpec entitySpec,
      @Nonnull final Set<String> sharedHasValues,
      @Nonnull final ParsedUrnNames parsedUrns,
      @Nonnull final Map<String, ArrayNode> fieldPathLeaves,
      @Nonnull final Urn urn,
      @Nonnull final OperationContext opContext,
      @Nullable final ObjectNode previousSearchDocument,
      final boolean diffEmbeddingProfiles) {
    final String aspectName = aspectSpec.getName();
    final ObjectNode rootFields = projectedFields.deepCopy();
    rootFields.remove(URN_FIELD);
    rootFields.remove(ASPECT_JSON_FIELD);

    final ObjectNode aspectFields = projectedFields.deepCopy();
    aspectFields.remove(URN_FIELD);
    omitDirectHasValuesFromAspect(aspectSpec, aspectFields);
    for (String name : sharedHasValues) {
      // Drop a stored root true or false. The indexed term comes from copy_to.
      rootFields.putNull(name);
      final JsonNode aspectValue = aspectFields.get(name);
      if (aspectValue == null || !aspectValue.isBoolean() || !aspectValue.booleanValue()) {
        aspectFields.remove(name);
      }
    }
    addSystemMetadata(opContext, aspectFields, systemMetadata);
    // Kept on the aspect so a later partial update of another aspect does not replace it.
    // An empty array clears a name this field no longer contributes.
    parsedUrns
        .names()
        .forEach(
            (fieldName, values) -> {
              aspectFields.set(fieldName, values);
            });
    fieldPathLeaves.forEach(aspectFields::set);
    // A URN label is an object filled by copy_to. Clear a previously stored string.
    for (String fieldName : parsedUrns.rootFields()) {
      rootFields.putNull(fieldName);
    }

    if (SEMANTIC_CONTENT_ASPECT_NAME.equals(aspectName)) {
      aspectFields.remove(EMBEDDINGS_FIELD);
      if (vectorGate.isEntityEligible(entitySpec)) {
        filterRetiredModelsAndValidateVectorDimensions(opContext, rootFields);
        if (diffEmbeddingProfiles) {
          // Dimension checks need the chunks array. Strip unchanged vectors only after that.
          retainChangedEmbeddingProfiles(rootFields, previousSearchDocument);
        }
      } else {
        retainEmbeddingRemovals(rootFields);
      }
      putParsedUrnName(rootFields, urn, opContext.getEntityRegistry());
      return new ProjectedAspect(aspectName, rootFields, aspectFields, true);
    }

    putParsedUrnName(rootFields, urn, opContext.getEntityRegistry());
    return new ProjectedAspect(aspectName, rootFields, aspectFields, rootOnly);
  }

  /**
   * An entity type the gate does not accept gets no vectors, but an old profile may still be in its
   * document, and SQL lets it be removed. A null profile is a removal and is kept so the index
   * follows SQL; everything else is dropped.
   */
  private static void retainEmbeddingRemovals(@Nonnull final ObjectNode rootFields) {
    final JsonNode embeddings = rootFields.get(EMBEDDINGS_FIELD);
    if (!(embeddings instanceof ObjectNode embeddingsObject)) {
      rootFields.remove(EMBEDDINGS_FIELD);
      return;
    }
    final Iterator<Map.Entry<String, JsonNode>> profiles = embeddingsObject.fields();
    while (profiles.hasNext()) {
      if (!profiles.next().getValue().isNull()) {
        profiles.remove();
      }
    }
    if (embeddingsObject.isEmpty()) {
      rootFields.remove(EMBEDDINGS_FIELD);
    }
  }

  /**
   * A partial update merges, so an unchanged profile would resend its vectors. Drop a profile that
   * matches the previous one, and inside a changed profile drop fields that match, including {@code
   * chunks} when the vectors did not change. A null profile is a removal and stays.
   */
  private static void retainChangedEmbeddingProfiles(
      @Nonnull final ObjectNode rootFields, @Nullable final ObjectNode previousSearchDocument) {
    final JsonNode embeddings = rootFields.get(EMBEDDINGS_FIELD);
    if (!(embeddings instanceof ObjectNode currentEmbeddings)) {
      return;
    }
    final JsonNode previousEmbeddings =
        previousSearchDocument == null ? null : previousSearchDocument.get(EMBEDDINGS_FIELD);
    if (!(previousEmbeddings instanceof ObjectNode previousProfiles)) {
      return;
    }
    final Iterator<Map.Entry<String, JsonNode>> profiles = currentEmbeddings.fields();
    while (profiles.hasNext()) {
      final Map.Entry<String, JsonNode> profile = profiles.next();
      final JsonNode currentProfile = profile.getValue();
      if (currentProfile == null || currentProfile.isNull() || !currentProfile.isObject()) {
        continue;
      }
      final JsonNode previousProfile = previousProfiles.get(profile.getKey());
      if (previousProfile == null || previousProfile.isNull() || !previousProfile.isObject()) {
        continue;
      }
      if (currentProfile.equals(previousProfile)) {
        profiles.remove();
        continue;
      }
      retainChangedFields((ObjectNode) currentProfile, (ObjectNode) previousProfile);
    }
    if (currentEmbeddings.isEmpty()) {
      rootFields.remove(EMBEDDINGS_FIELD);
    }
  }

  private static void retainChangedFields(
      @Nonnull final ObjectNode current, @Nonnull final ObjectNode previous) {
    final Iterator<Map.Entry<String, JsonNode>> fields = current.fields();
    while (fields.hasNext()) {
      final Map.Entry<String, JsonNode> field = fields.next();
      final JsonNode previousValue = previous.get(field.getKey());
      if (previousValue != null && field.getValue().equals(previousValue)) {
        fields.remove();
      }
    }
  }

  private void nullAbsentConfiguredEmbeddingModels(@Nonnull final ObjectNode rootFields) {
    final JsonNode embeddings = rootFields.get(EMBEDDINGS_FIELD);
    if (!(embeddings instanceof ObjectNode embeddingsObject)) {
      return;
    }
    for (String modelKey : vectorGate.modelDimensions().keySet()) {
      if (!embeddingsObject.has(modelKey)) {
        embeddingsObject.putNull(modelKey);
      }
    }
  }

  private void filterRetiredModelsAndValidateVectorDimensions(
      @Nonnull final OperationContext opContext, @Nonnull final ObjectNode rootFields) {
    final JsonNode embeddings = rootFields.get(EMBEDDINGS_FIELD);
    if (!(embeddings instanceof ObjectNode embeddingsObject)) {
      return;
    }
    final Iterator<Map.Entry<String, JsonNode>> models = embeddingsObject.fields();
    while (models.hasNext()) {
      final Map.Entry<String, JsonNode> model = models.next();
      // A null profile is a removal. A retired model's stored profile can still be removed in SQL,
      // so the index has to follow.
      if (!vectorGate.isModelConfigured(model.getKey()) && !model.getValue().isNull()) {
        models.remove();
      }
    }
    vectorGate
        .modelDimensions()
        .forEach(
            (modelKey, expectedDimension) -> {
              final JsonNode model = embeddingsObject.get(modelKey);
              // A null profile removes the key. It has no chunks to validate, and dropping it would
              // leave the stored vectors in place on a merge.
              if (model == null || model.isNull() || model.isMissingNode()) {
                return;
              }
              final String rejection = invalidModelReason(modelKey, model);
              if (rejection != null) {
                // Drop only this model's vectors so the lexical document still indexes; throwing
                // here would fail the whole MCL batch and poison-pill the entity into endless
                // retries over one bad embedding.
                opContext
                    .getMetricUtils()
                    .ifPresent(
                        metricUtils ->
                            metricUtils.increment(
                                V3SearchDocumentProjector.class, "vectorModelDropped", 1));
                if (loggedInvalidModels.add(modelKey)) {
                  log.warn(
                      "Dropping semantic embeddings for model '{}' from search document: {} "
                          + "(further occurrences for this model are suppressed; see the "
                          + "vectorModelDropped metric for volume)",
                      modelKey,
                      rejection);
                }
                embeddingsObject.remove(modelKey);
              }
            });
  }

  @Nullable
  private String invalidModelReason(@Nonnull final String modelKey, @Nonnull final JsonNode model) {
    final JsonNode chunks = model.get("chunks");
    if (chunks == null || !chunks.isArray()) {
      return "missing chunks array";
    }
    for (JsonNode chunk : chunks) {
      final JsonNode vector = chunk.get("vector");
      final int size = vector != null && vector.isArray() ? vector.size() : 0;
      if (!vectorGate.isValidDimension(modelKey, size)) {
        return "vector has "
            + size
            + " dimensions; configured mapping expects "
            + vectorGate.modelDimensions().get(modelKey);
      }
    }
    return null;
  }

  private static void putParsedUrnName(
      @Nonnull final ObjectNode rootFields,
      @Nonnull final Urn urn,
      @Nonnull final EntityRegistry entityRegistry) {
    final String identity = UrnSearchIdentity.identity(urn, entityRegistry);
    if (!identity.isEmpty()) {
      rootFields.put(MappingConstants.URN_NAME_FIELD, identity);
    }
  }

  private static void addSystemMetadata(
      @Nonnull final OperationContext opContext,
      @Nonnull final ObjectNode aspectFields,
      @Nullable final SystemMetadata systemMetadata) {
    if (systemMetadata == null) {
      return;
    }
    try {
      aspectFields.set(
          SYSTEM_METADATA_FIELD,
          opContext.getObjectMapper().readTree(RecordUtils.toJsonString(systemMetadata)));
    } catch (Exception e) {
      throw propagate("Failed to serialize system metadata for V3 projected aspect", e);
    }
  }

  private record ParsedUrnNames(
      @Nonnull Map<String, ArrayNode> names, @Nonnull Set<String> rootFields) {}

  private static RuntimeException propagate(
      @Nonnull final String message, @Nonnull final Exception exception) {
    // A GMS read can fail transiently. Wrapping it as a plain illegal state makes the live
    // batch skip the aspect and commit the offset, so the write is never retried.
    if (hasRetryableRead(exception)) {
      return exception instanceof RetryableIndexingException retryable
          ? retryable
          : new RetryableIndexingException(message, exception);
    }
    if (exception instanceof RuntimeException runtimeException) {
      return runtimeException;
    }
    return new IllegalStateException(message, exception);
  }

  private static boolean hasRetryableRead(@Nonnull final Throwable exception) {
    Throwable current = exception;
    while (current != null) {
      if (current instanceof RemoteInvocationException
          || current instanceof RetryableIndexingException) {
        return true;
      }
      Throwable cause = current.getCause();
      if (cause == current) {
        break;
      }
      current = cause;
    }
    return false;
  }

  private static ObjectNode getOrCreateObject(
      @Nonnull final ObjectNode parent, @Nonnull final String fieldName) {
    final JsonNode existing = parent.get(fieldName);
    if (existing instanceof ObjectNode) {
      return (ObjectNode) existing;
    }
    final ObjectNode created = JsonNodeFactory.instance.objectNode();
    parent.set(fieldName, created);
    return created;
  }

  private static void copyFields(
      @Nonnull final ObjectNode source, @Nonnull final ObjectNode target) {
    final Iterator<Map.Entry<String, JsonNode>> fields = source.fields();
    fields.forEachRemaining(entry -> target.set(entry.getKey(), entry.getValue().deepCopy()));
  }

  public record ProjectedAspect(
      @Nonnull String aspectName,
      @Nonnull ObjectNode rootFields,
      @Nonnull ObjectNode aspectFields,
      boolean rootOnly) {}
}
