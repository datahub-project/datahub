package com.linkedin.metadata.search.transformer;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.models.StructuredPropertyUtils.toElasticsearchFieldName;
import static com.linkedin.metadata.models.annotation.SearchableAnnotation.OBJECT_FIELD_TYPES;
import static com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2MappingsBuilder.SYSTEM_CREATED_FIELD;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.client.EntityClientAspectRetriever;
import com.linkedin.metadata.entity.EntityUtils;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.SearchScoreFieldSpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.SearchableRefFieldSpec;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.annotation.SearchableAnnotation.FieldType;
import com.linkedin.metadata.models.annotation.SearchableRefAnnotation;
import com.linkedin.metadata.models.extractor.FieldExtractor;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.index.entity.SemanticEmbeddingMappings;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.UrnSearchIdentity;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.search.utils.SearchDocumentSanitizer;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

/**
 * Class that provides a utility function that transforms the snapshot object into a search document
 */
@Slf4j
@RequiredArgsConstructor
public class SearchDocumentTransformer {
  // Number of elements to index for a given array.
  // The cap improves search speed when having fields with a large number of elements
  private final int maxArrayLength;

  private final int maxObjectKeys;

  // Maximum customProperties value length
  private final int maxValueLength;

  /**
   * When true, omit string-backed structured property values whose UTF-8 length exceeds {@link
   * #keywordMaxLength} from the search document (they remain in primary storage).
   */
  private final boolean dropOversizedKeywordValuesFromIndex;

  /**
   * UTF-8 byte threshold for omitting string-backed structured properties from the search document.
   * Callers pass {@link ESUtils#KEYWORD_MAXLENGTH} unless a different configured limit is in use.
   */
  private final int keywordMaxLength;

  /**
   * Aspects that contain semantic/embedding data for vector search. These aspects are transformed
   * specially to extract embeddings and write them to the search index.
   */
  public static final Set<String> SEMANTIC_DATA_ASPECTS = Set.of("semanticContent");

  private static final String BROWSE_PATH_V2_DELIMITER = "␟";

  /**
   * Set while a Search V3 document is projected. That path reads structured-property definitions
   * through the entity-client cache.
   */
  private static final ThreadLocal<Integer> V3_PROJECTION_DEPTH = ThreadLocal.withInitial(() -> 0);

  /**
   * Search V3 copies a business attribute's searchable fields only when this is set. The default
   * stores the URN from the event. V2 expansion does not read this flag.
   */
  @Getter @Setter private boolean v3BusinessAttributeExpansionEnabled;

  /**
   * Maximum number of distinct clean columns/fields to index per aspect with a {@code
   * SchemaFieldPath} field ({@code schemaMetadata}, {@code apiSignature}, {@code inputFields}) in
   * Search V3. {@code fieldPaths} holds up to {@code maxColumns} distinct clean paths (copied into
   * {@code qualifiedName_1}), and deduplicated leaf names are projected separately into {@code
   * _aspects.<aspect>.<field>__leaf_name} (copied into {@code name_1}). Non-positive values fall
   * back to {@link #maxArrayLength}.
   */
  @Getter @Setter private int maxColumns;

  private List<SearchDocumentEnricher> enrichers = List.of();

  public void setEnrichers(@Nullable List<SearchDocumentEnricher> enrichers) {
    this.enrichers = enrichers == null ? List.of() : List.copyOf(enrichers);
  }

  public SearchDocumentTransformer(
      final int maxArrayLength, final int maxObjectKeys, final int maxValueLength) {
    this(maxArrayLength, maxObjectKeys, maxValueLength, false, ESUtils.KEYWORD_MAXLENGTH);
  }

  public static boolean v3ProjectionActive() {
    return V3_PROJECTION_DEPTH.get() > 0;
  }

  public static void beginV3Projection() {
    V3_PROJECTION_DEPTH.set(V3_PROJECTION_DEPTH.get() + 1);
  }

  public static void endV3Projection() {
    int depth = V3_PROJECTION_DEPTH.get();
    if (depth <= 1) {
      V3_PROJECTION_DEPTH.remove();
    } else {
      V3_PROJECTION_DEPTH.set(depth - 1);
    }
  }

  private static boolean v3Projection() {
    return V3_PROJECTION_DEPTH.get() > 0;
  }

  @Nonnull
  private static AspectRetriever structuredPropertyRetriever(
      @Nonnull final OperationContext opContext) {
    if (v3Projection() && opContext.getRetrieverContext() != null) {
      AspectRetriever caching = opContext.getRetrieverContext().getCachingAspectRetriever();
      if (caching instanceof EntityClientAspectRetriever) {
        return caching;
      }
    }
    return opContext.getAspectRetriever();
  }

  public Optional<String> transformSnapshot(
      final RecordTemplate snapshot, final EntitySpec entitySpec, final Boolean forDelete) {
    final Map<SearchableFieldSpec, List<Object>> extractedSearchableFields =
        FieldExtractor.extractFieldsFromSnapshot(
                snapshot, entitySpec, AspectSpec::getSearchableFieldSpecs, maxValueLength)
            .entrySet()
            // Delete expects urn to be preserved
            .stream()
            .filter(
                entry ->
                    !forDelete
                        || !"urn".equals(entry.getKey().getSearchableAnnotation().getFieldName()))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    final Map<SearchScoreFieldSpec, List<Object>> extractedSearchScoreFields =
        FieldExtractor.extractFieldsFromSnapshot(
            snapshot, entitySpec, AspectSpec::getSearchScoreFieldSpecs, maxValueLength);
    if (extractedSearchableFields.isEmpty() && extractedSearchScoreFields.isEmpty()) {
      return Optional.empty();
    }
    final ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    searchDocument.put("urn", snapshot.data().get("urn").toString());
    extractedSearchableFields.forEach(
        (key, value) ->
            setSearchableValue(
                key, value, searchDocument, forDelete, AuditStampUtils.createDefaultAuditStamp()));
    extractedSearchScoreFields.forEach(
        (key, values) -> setSearchScoreValue(key, values, searchDocument, forDelete));
    return Optional.of(searchDocument.toString());
  }

  public static ObjectNode withSystemCreated(
      ObjectNode searchDocument,
      @Nonnull ChangeType changeType,
      @Nonnull EntitySpec entitySpec,
      @Nonnull AspectSpec aspectSpec,
      @Nonnull final AuditStamp auditStamp) {

    // relies on the MCP processor preventing unneeded key aspects
    if (Set.of(ChangeType.CREATE, ChangeType.CREATE_ENTITY, ChangeType.UPSERT).contains(changeType)
        && entitySpec.getKeyAspectName().equals(aspectSpec.getName())) {
      searchDocument.put(SYSTEM_CREATED_FIELD, auditStamp.getTime());
    }
    return searchDocument;
  }

  /**
   * The document to write to a V2 base entity index: a copy without the semantic-only root fields
   * ({@link SemanticEmbeddingMappings#V2_BASE_EXCLUDED_ROOT_FIELDS}), which belong to the semantic
   * sidecar. Empty when stripping removed those fields and left nothing but {@code urn}, so a
   * semanticContent-only event has nothing to write to the base index. A document that carried none
   * of those fields is returned unchanged, including a urn-only one from an aspect with no
   * searchable fields.
   */
  public static Optional<ObjectNode> toV2BaseIndexDocument(@Nonnull ObjectNode searchDocument) {
    final ObjectNode copy = searchDocument.deepCopy();
    boolean removedAny = false;
    for (String field : SemanticEmbeddingMappings.V2_BASE_EXCLUDED_ROOT_FIELDS) {
      removedAny |= copy.remove(field) != null;
    }
    if (removedAny && copy.size() == 1 && copy.has("urn")) {
      return Optional.empty();
    }
    return Optional.of(copy);
  }

  /**
   * While initially created to handle object type UPSERTS where the new value to upsert removes a
   * previous key for enabling structured properties, this has been extended for removing other
   * fields and nested values.
   *
   * <p>Original Structured Properties Example
   *
   * <p>New => { "structuredProperties.foobar": "value1" } Old => { "structuredProperties.foobar":
   * "value1" "structuredProperties.foobar2": "value2" } Expected => {
   * "structuredProperties.foobar": "value1" "structuredProperties.foobar2": null }
   *
   * <p>Handles removing fields that were present in the previous document but are not in the new
   * document. This method performs a deep comparison of all fields (including nested fields) and
   * sets any missing fields to null in the resulting document.
   *
   * <p>The implementation handles both: - Flat fields with dots in their names which are escaped
   * later. (like "structuredProperties.prop1") - Actual nested object structures
   *
   * <p>NOTE: This method mutates the input searchDocument object.
   *
   * @param searchDocument The new search document (will be mutated)
   * @param previousSearchDocument The previous search document (can be null)
   * @return The mutated search document with removed fields set to null
   */
  public static ObjectNode handleRemoveFields(
      @Nonnull ObjectNode searchDocument, @Nullable ObjectNode previousSearchDocument) {
    if (previousSearchDocument == null) {
      return searchDocument;
    }

    // Process fields recursively
    processFieldsForRemoval(searchDocument, previousSearchDocument);

    return searchDocument;
  }

  /** Recursively processes fields to find and null out removed ones. */
  private static void processFieldsForRemoval(ObjectNode current, JsonNode previous) {
    if (previous == null || !previous.isObject()) {
      return;
    }

    Iterator<Map.Entry<String, JsonNode>> prevFields = previous.fields();
    while (prevFields.hasNext()) {
      Map.Entry<String, JsonNode> entry = prevFields.next();
      String fieldName = entry.getKey();
      JsonNode prevValue = entry.getValue();
      JsonNode currentValue = current.get(fieldName);

      if (currentValue == null) {
        if ("structuredPropertyRankFeatures".equals(fieldName) && prevValue.isObject()) {
          // rank_features rejects a null field and accepts nulls for individual feature keys.
          ObjectNode removedFeatures = JsonNodeFactory.instance.objectNode();
          prevValue
              .fieldNames()
              .forEachRemaining(
                  feature -> removedFeatures.set(feature, JsonNodeFactory.instance.nullNode()));
          current.set(fieldName, removedFeatures);
        } else {
          current.set(fieldName, JsonNodeFactory.instance.nullNode());
        }
      } else if (currentValue.isObject() && prevValue.isObject()) {
        // Both are objects, recurse into them
        processFieldsForRemoval((ObjectNode) currentValue, prevValue);
      }
      // If current exists but types don't match (one is object, other isn't),
      // we don't recurse - the field was replaced with a different type
    }
  }

  public Optional<ObjectNode> transformAspect(
      @Nonnull OperationContext opContext,
      final @Nonnull Urn urn,
      final @Nullable RecordTemplate aspect,
      final @Nonnull AspectSpec aspectSpec,
      final Boolean forDelete,
      final AuditStamp mclCreateAuditStamp)
      throws RemoteInvocationException, URISyntaxException {
    final EntitySpec entitySpec = opContext.getEntityRegistry().getEntitySpec(urn.getEntityType());
    final Map<SearchableFieldSpec, List<Object>> extractedSearchableFields =
        FieldExtractor.extractFields(
            aspect,
            withSiblingFieldPathSpecs(aspectSpec, entityDocumentFieldSpecs(entitySpec, aspectSpec)),
            maxValueLength);
    final Map<SearchableRefFieldSpec, List<Object>> extractedSearchRefFields =
        FieldExtractor.extractFields(
            aspect, aspectSpec.getSearchableRefFieldSpecs(), maxValueLength);
    final Map<SearchScoreFieldSpec, List<Object>> extractedSearchScoreFields =
        FieldExtractor.extractFields(aspect, aspectSpec.getSearchScoreFieldSpecs(), maxValueLength);

    Optional<ObjectNode> result = Optional.empty();

    final ObjectNode searchDocument = JsonNodeFactory.instance.objectNode();
    searchDocument.put("urn", urn.toString());

    // Check if the entity has any searchable aspects
    boolean entityHasSearchableAspects = !entitySpec.getSearchableFieldSpecs().isEmpty();

    if (!extractedSearchableFields.isEmpty()
        || !extractedSearchScoreFields.isEmpty()
        || !extractedSearchRefFields.isEmpty()) {
      orderedForProjection(extractedSearchableFields)
          .forEach(
              entry ->
                  setSearchableValue(
                      entry.getKey(),
                      entry.getValue(),
                      searchDocument,
                      forDelete,
                      mclCreateAuditStamp));
      extractedSearchRefFields.forEach(
          (key, values) ->
              setSearchableRefValue(
                  opContext, key, values, searchDocument, forDelete, mclCreateAuditStamp));
      extractedSearchScoreFields.forEach(
          (key, values) -> setSearchScoreValue(key, values, searchDocument, forDelete));
      result = Optional.of(searchDocument);
    } else if (entityHasSearchableAspects) {
      // If entity has searchable aspects but current aspect has no searchable fields,
      // still create a search document with just the URN
      result = Optional.of(searchDocument);
    }

    if (STRUCTURED_PROPERTIES_ASPECT_NAME.equals(aspectSpec.getName())) {
      // A delete MCL carries no record. The projector removes fields from the previous document,
      // so there is nothing to read here. Dereferencing the record aborts the whole batch.
      if (aspect != null) {
        setStructuredPropertiesSearchValue(
            opContext, new StructuredProperties(aspect.data()), searchDocument, forDelete);
      }
      result = Optional.of(searchDocument);
    }

    // Handle semantic data aspects (embeddings for vector search)
    if (SEMANTIC_DATA_ASPECTS.contains(aspectSpec.getName())) {
      setSemanticContentSearchValue(aspect, searchDocument, forDelete);
      result = Optional.of(searchDocument);
    }

    if (result.isPresent()) {
      for (SearchDocumentEnricher enricher : enrichers) {
        enricher.enrich(
            opContext, urn, aspectSpec, aspect, searchDocument, Boolean.TRUE.equals(forDelete));
      }
    }
    return result;
  }

  /**
   * A timeseries aspect is written into the entity document as a partial update, so a field it
   * shares with a versioned aspect of the same entity (both include the same record, e.g.
   * CustomProperties or ExternalReference) would replace that aspect's value on every event, or
   * clear it when the event does not carry the field. The versioned aspect owns such a field.
   */
  private static List<SearchableFieldSpec> entityDocumentFieldSpecs(
      @Nonnull final EntitySpec entitySpec, @Nonnull final AspectSpec aspectSpec) {
    if (!aspectSpec.isTimeseries()) {
      return aspectSpec.getSearchableFieldSpecs();
    }
    final Set<String> versionedFieldNames =
        entitySpec.getAspectSpecs().stream()
            .filter(spec -> !spec.isTimeseries())
            .flatMap(spec -> spec.getSearchableFieldSpecs().stream())
            .map(spec -> spec.getSearchableAnnotation().getFieldName())
            .collect(Collectors.toSet());
    return aspectSpec.getSearchableFieldSpecs().stream()
        .filter(
            spec -> !versionedFieldNames.contains(spec.getSearchableAnnotation().getFieldName()))
        .collect(Collectors.toList());
  }

  public void setSearchableValue(
      final SearchableFieldSpec fieldSpec,
      final List<Object> fieldValues,
      final ObjectNode searchDocument,
      final Boolean forDelete,
      final AuditStamp mclCreatedAuditStamp) {
    DataSchema.Type valueType = fieldSpec.getPegasusSchema().getType();
    Optional<Object> firstValue = fieldValues.stream().findFirst();
    boolean isArray = fieldSpec.isArray();

    // Set hasValues field if exists
    fieldSpec
        .getSearchableAnnotation()
        .getHasValuesFieldName()
        .ifPresent(
            fieldName -> {
              if (forDelete) {
                searchDocument.set(fieldName, JsonNodeFactory.instance.booleanNode(false));
                return;
              }
              if (valueType == DataSchema.Type.BOOLEAN) {
                searchDocument.set(
                    fieldName,
                    JsonNodeFactory.instance.booleanNode((Boolean) firstValue.orElse(false)));
              } else {
                final boolean hasValue;
                if (DataSchema.Type.STRING.equals(valueType)) {
                  hasValue = firstValue.isPresent() && !String.valueOf(firstValue.get()).isEmpty();
                } else {
                  hasValue = !fieldValues.isEmpty();
                }
                // Several fields in one aspect share this boolean. An empty source must not
                // clear a true another source in this same aspect already published. A later
                // aspect is its own document, so this guard cannot see it. Inline column
                // documentation also declares hasDescription; Search V3 indexes that copy as
                // hasDescription_1, and this write keeps the declared name.
                if (hasValue || !searchDocument.path(fieldName).asBoolean(false)) {
                  searchDocument.set(fieldName, JsonNodeFactory.instance.booleanNode(hasValue));
                }
              }
            });

    // Set numValues field if exists
    fieldSpec
        .getSearchableAnnotation()
        .getNumValuesFieldName()
        .ifPresent(
            fieldName -> {
              if (forDelete) {
                searchDocument.set(fieldName, JsonNodeFactory.instance.numberNode((Integer) 0));
                return;
              }
              switch (valueType) {
                case INT:
                  searchDocument.set(
                      fieldName,
                      JsonNodeFactory.instance.numberNode((Integer) firstValue.orElse(0)));
                  break;
                case LONG:
                  searchDocument.set(
                      fieldName, JsonNodeFactory.instance.numberNode((Long) firstValue.orElse(0L)));
                  break;
                default:
                  searchDocument.set(
                      fieldName, JsonNodeFactory.instance.numberNode(fieldValues.size()));
                  break;
              }
            });

    final String fieldName = fieldSpec.getSearchableAnnotation().getFieldName();
    final FieldType fieldType = fieldSpec.getSearchableAnnotation().getFieldType();

    if (forDelete) {
      searchDocument.set(fieldName, JsonNodeFactory.instance.nullNode());
      return;
    }

    if (ESUtils.getSystemModifiedAtFieldName(fieldSpec).isPresent()) {
      String modifiedAtFieldName = ESUtils.getSystemModifiedAtFieldName(fieldSpec).get();
      searchDocument.set(
          modifiedAtFieldName,
          JsonNodeFactory.instance.numberNode((Long) mclCreatedAuditStamp.getTime()));
    }

    if (isArray
        || (valueType == DataSchema.Type.MAP
            && !OBJECT_FIELD_TYPES.contains(fieldType)
            && fieldType != FieldType.RANK_FEATURES)) {
      if (fieldType == FieldType.BROWSE_PATH_V2) {
        String browsePathV2Value = getBrowsePathV2Value(fieldValues);
        searchDocument.set(fieldName, JsonNodeFactory.instance.textNode(browsePathV2Value));
      } else if (v3Projection() && fieldSpec.getSearchableAnnotation().isV3FieldPath()) {
        searchDocument.set(
            fieldName,
            buildV3FieldPathsArray(
                searchDocument.get(fieldName), fieldValues, valueType, fieldType, fieldSpec));
      } else {
        ArrayNode arrayNode = JsonNodeFactory.instance.arrayNode();
        fieldValues
            .subList(0, Math.min(fieldValues.size(), maxArrayLength))
            .forEach(
                value ->
                    getNodeForValue(valueType, value, fieldType, fieldSpec)
                        .ifPresent(arrayNode::add));
        searchDocument.set(fieldName, arrayNode);
      }
    } else if (valueType == DataSchema.Type.MAP && FieldType.MAP_ARRAY.equals(fieldType)) {
      ObjectNode dictDoc = JsonNodeFactory.instance.objectNode();
      fieldValues
          .subList(0, Math.min(fieldValues.size(), maxObjectKeys))
          .forEach(
              fieldValue -> {
                String[] keyValues = fieldValue.toString().split("=");
                String key = keyValues[0];
                ArrayNode values = JsonNodeFactory.instance.arrayNode();
                Arrays.stream(keyValues[1].substring(1, keyValues[1].length() - 1).split(", "))
                    .forEach(
                        v -> {
                          if (!v.isEmpty()) {
                            values.add(v);
                          }
                        });
                dictDoc.set(key, values);
              });
      searchDocument.set(fieldName, dictDoc);
    } else if (valueType == DataSchema.Type.MAP) {
      ObjectNode dictDoc = JsonNodeFactory.instance.objectNode();
      fieldValues
          .subList(0, Math.min(fieldValues.size(), maxObjectKeys))
          .forEach(
              fieldValue -> {
                String entry = fieldValue.toString();
                String[] keyValues = entry.split("=");
                String key = keyValues[0], value = "";
                if (keyValues.length > 1) {
                  value = keyValues[1];
                  if (fieldType == FieldType.RANK_FEATURES) {
                    // A feature key may itself contain '='. The weight is the part after the last
                    // '='. Split there, then keep only a key and weight the rank_features mapper
                    // can index.
                    int separator = entry.lastIndexOf('=');
                    key = indexableRankFeatureKey(entry.substring(0, separator));
                    value = entry.substring(separator + 1);
                    if (key == null || !isIndexableRankFeatureWeight(value)) {
                      return;
                    }
                  }
                  if (((MapDataSchema) fieldSpec.getPegasusSchema())
                      .getValues()
                      .getType()
                      .equals(DataSchema.Type.BOOLEAN)) {
                    dictDoc.set(
                        key, JsonNodeFactory.instance.booleanNode(Boolean.parseBoolean(value)));
                  } else if (((MapDataSchema) fieldSpec.getPegasusSchema())
                      .getValues()
                      .getType()
                      .equals(DataSchema.Type.INT)) {
                    dictDoc.set(key, JsonNodeFactory.instance.numberNode(Integer.parseInt(value)));
                  } else if (((MapDataSchema) fieldSpec.getPegasusSchema())
                      .getValues()
                      .getType()
                      .equals(DataSchema.Type.DOUBLE)) {
                    dictDoc.set(
                        key, JsonNodeFactory.instance.numberNode(Double.parseDouble(value)));
                  } else if (((MapDataSchema) fieldSpec.getPegasusSchema())
                      .getValues()
                      .getType()
                      .equals(DataSchema.Type.LONG)) {
                    dictDoc.set(key, JsonNodeFactory.instance.numberNode(Long.parseLong(value)));
                  } else if (((MapDataSchema) fieldSpec.getPegasusSchema())
                      .getValues()
                      .getType()
                      .equals(DataSchema.Type.FLOAT)) {
                    dictDoc.set(key, JsonNodeFactory.instance.numberNode(Float.parseFloat(value)));
                  } else {
                    dictDoc.put(key, value);
                  }
                } else {
                  dictDoc.put(key, value);
                }
              });
      searchDocument.set(fieldName, dictDoc);
    } else if (!fieldValues.isEmpty()) {
      getNodeForValue(valueType, fieldValues.get(0), fieldType, fieldSpec)
          .ifPresent(node -> searchDocument.set(fieldName, node));
    }
  }

  public void setSearchScoreValue(
      final SearchScoreFieldSpec fieldSpec,
      final List<Object> fieldValues,
      final ObjectNode searchDocument,
      final Boolean forDelete) {
    DataSchema.Type valueType = fieldSpec.getPegasusSchema().getType();

    final String fieldName = fieldSpec.getSearchScoreAnnotation().getFieldName();

    if (forDelete) {
      searchDocument.set(fieldName, JsonNodeFactory.instance.nullNode());
      return;
    }

    if (fieldValues.isEmpty()) {
      return;
    }

    final Object fieldValue = fieldValues.get(0);
    switch (valueType) {
      case INT:
        searchDocument.set(fieldName, JsonNodeFactory.instance.numberNode((Integer) fieldValue));
        return;
      case LONG:
        searchDocument.set(fieldName, JsonNodeFactory.instance.numberNode((Long) fieldValue));
        return;
      case FLOAT:
        searchDocument.set(fieldName, JsonNodeFactory.instance.numberNode((Float) fieldValue));
        return;
      case DOUBLE:
        searchDocument.set(fieldName, JsonNodeFactory.instance.numberNode((Double) fieldValue));
        return;
      default:
        // Only the above types are supported
        throw new IllegalArgumentException(
            String.format(
                "SearchScore fields must be a numeric type: field %s, value %s",
                fieldName, fieldValue));
    }
  }

  /**
   * The model keeps one searchable field per name in an aspect. {@code apiSignature} holds two
   * {@code SchemaField} arrays, so only {@code inputFields} has a {@code fieldPaths} spec and the
   * output columns have none. For Search V3 this adds the same field-path spec for every other
   * array of that record in the aspect. Search V2 keeps the specs the model declares.
   */
  private static List<SearchableFieldSpec> withSiblingFieldPathSpecs(
      @Nonnull final AspectSpec aspectSpec, @Nonnull final List<SearchableFieldSpec> fieldSpecs) {
    if (!v3Projection()
        || fieldSpecs.stream().noneMatch(spec -> spec.getSearchableAnnotation().isV3FieldPath())) {
      return fieldSpecs;
    }
    final Set<PathSpec> declaredPaths =
        fieldSpecs.stream().map(SearchableFieldSpec::getPath).collect(Collectors.toSet());
    final List<SearchableFieldSpec> result = new ArrayList<>(fieldSpecs);
    for (SearchableFieldSpec spec : fieldSpecs) {
      final List<String> path = spec.getPath().getPathComponents();
      if (!spec.getSearchableAnnotation().isV3FieldPath()
          || path.size() < 2
          || !PathSpec.WILDCARD.equals(path.get(1))) {
        continue;
      }
      final RecordDataSchema schema = aspectSpec.getPegasusSchema();
      final Optional<DataSchema> items = arrayItems(schema.getField(path.get(0)));
      if (items.isEmpty()) {
        continue;
      }
      for (RecordDataSchema.Field sibling : schema.getFields()) {
        final List<String> siblingPath = new ArrayList<>(path);
        siblingPath.set(0, sibling.getName());
        final PathSpec siblingSpec = new PathSpec(siblingPath);
        if (arrayItems(sibling).equals(items) && declaredPaths.add(siblingSpec)) {
          result.add(
              new SearchableFieldSpec(
                  siblingSpec, spec.getSearchableAnnotation(), spec.getPegasusSchema()));
        }
      }
    }
    return result;
  }

  private static Optional<DataSchema> arrayItems(@Nullable final RecordDataSchema.Field field) {
    return field != null
            && field.getType().getDereferencedDataSchema() instanceof ArrayDataSchema array
        ? Optional.of(array.getItems().getDereferencedDataSchema())
        : Optional.empty();
  }

  /**
   * Extraction returns a hash map, so its order is arbitrary. Search V3 merges {@code
   * SchemaFieldPath} fields that share a name under one cap, so those are visited in path order to
   * keep the same columns on every run ({@code inputFields} before {@code outputFields}).
   */
  private static List<Map.Entry<SearchableFieldSpec, List<Object>>> orderedForProjection(
      @Nonnull final Map<SearchableFieldSpec, List<Object>> extractedFields) {
    final List<Map.Entry<SearchableFieldSpec, List<Object>>> entries =
        new ArrayList<>(extractedFields.entrySet());
    if (v3Projection()) {
      entries.sort(
          Comparator.comparing(
              entry ->
                  entry.getKey().getSearchableAnnotation().isV3FieldPath()
                      ? entry.getKey().getPath().toString()
                      : ""));
    }
    return entries;
  }

  /**
   * Distinct clean paths for one aspect. {@code existing} holds paths already written by another
   * field of the same aspect ({@code apiSignature} has inputs and outputs). They are kept, and
   * count toward the cap.
   */
  private ArrayNode buildV3FieldPathsArray(
      @Nullable final JsonNode existing,
      @Nonnull final List<Object> fieldValues,
      @Nonnull final DataSchema.Type valueType,
      @Nonnull final FieldType fieldType,
      @Nonnull final SearchableFieldSpec fieldSpec) {
    final int cap = maxColumns > 0 ? maxColumns : maxArrayLength;
    final LinkedHashSet<String> distinctCleanPaths = new LinkedHashSet<>();
    if (existing != null && existing.isArray()) {
      existing.forEach(path -> distinctCleanPaths.add(path.asText()));
    }
    for (Object rawValue : fieldValues) {
      if (distinctCleanPaths.size() >= cap) {
        break;
      }
      if (rawValue == null) {
        continue;
      }
      String cleaned = UrnSearchIdentity.cleanSchemaFieldPath(rawValue.toString());
      if (!cleaned.isEmpty()) {
        distinctCleanPaths.add(cleaned);
      }
    }
    ArrayNode arrayNode = JsonNodeFactory.instance.arrayNode();
    for (String value : distinctCleanPaths) {
      getNodeForValue(valueType, value, fieldType, fieldSpec).ifPresent(arrayNode::add);
    }
    return arrayNode;
  }

  private Optional<JsonNode> getNodeForValue(
      final DataSchema.Type schemaFieldType,
      final Object fieldValue,
      final FieldType fieldType,
      final SearchableFieldSpec fieldSpec) {
    switch (schemaFieldType) {
      case BOOLEAN:
        return Optional.of(JsonNodeFactory.instance.booleanNode((Boolean) fieldValue));
      case INT:
        return Optional.of(JsonNodeFactory.instance.numberNode((Integer) fieldValue));
      case LONG:
        return Optional.of(JsonNodeFactory.instance.numberNode((Long) fieldValue));
      case FLOAT:
        return Optional.of(JsonNodeFactory.instance.numberNode((Float) fieldValue));
      case DOUBLE:
        return Optional.of(JsonNodeFactory.instance.numberNode((Double) fieldValue));
      // By default run toString
      default:
        String value = fieldValue.toString();
        // Sanitize text fields based on annotation flag
        // This prevents OpenSearch indexing failures due to the 32KB term limit
        if ((fieldType == FieldType.TEXT || fieldType == FieldType.TEXT_PARTIAL)
            && fieldSpec.getSearchableAnnotation().isSanitizeRichText()) {
          value = SearchDocumentSanitizer.sanitizeForIndexing(value);
        }
        // Analyzed text is stored under a keyword parent. A term longer than Lucene's limit
        // rejects the whole document, so the indexed value is cut on a UTF-8 boundary.
        if (fieldType == FieldType.TEXT
            || fieldType == FieldType.TEXT_PARTIAL
            || fieldType == FieldType.WORD_GRAM) {
          String truncated =
              SearchDocumentSanitizer.truncateForIndexing(value, ESUtils.KEYWORD_MAXLENGTH);
          if (truncated != null && !truncated.equals(value)) {
            log.warn(
                "Truncated field '{}' from {} bytes to fit the {}-byte OpenSearch term limit",
                fieldSpec.getSearchableAnnotation().getFieldName(),
                value.getBytes(StandardCharsets.UTF_8).length,
                ESUtils.KEYWORD_MAXLENGTH);
            value = truncated;
          }
        }
        return value.isEmpty()
            ? Optional.of(JsonNodeFactory.instance.nullNode())
            : Optional.of(JsonNodeFactory.instance.textNode(value));
    }
  }

  /**
   * The browsePathsV2 aspect is a list of objects and the @Searchable annotation specifies a list
   * of strings that we receive. However, we want to aggregate those strings and store as a single
   * string in ElasticSearch so we can do prefix matching against it.
   */
  private String getBrowsePathV2Value(@Nonnull final List<Object> fieldValues) {
    List<String> stringValues = new ArrayList<>();
    fieldValues
        .subList(0, Math.min(fieldValues.size(), maxArrayLength))
        .forEach(
            value -> {
              if (value instanceof String) {
                stringValues.add((String) value);
              }
            });
    String aggregatedValue = String.join(BROWSE_PATH_V2_DELIMITER, stringValues);
    // ensure browse path v2 starts with our delimiter if it's not empty
    if (!aggregatedValue.equals("") && !aggregatedValue.startsWith(BROWSE_PATH_V2_DELIMITER)) {
      aggregatedValue = BROWSE_PATH_V2_DELIMITER + aggregatedValue;
    }
    return aggregatedValue;
  }

  private void setStructuredPropertiesSearchValue(
      @Nonnull OperationContext opContext,
      final StructuredProperties values,
      final ObjectNode searchDocument,
      final Boolean forDelete)
      throws RemoteInvocationException, URISyntaxException {
    Map<Urn, Set<StructuredPropertyValueAssignment>> propertyMap =
        values.getProperties().stream()
            .collect(
                Collectors.groupingBy(
                    StructuredPropertyValueAssignment::getPropertyUrn, Collectors.toSet()));

    Map<Urn, Map<String, Aspect>> definitions =
        structuredPropertyRetriever(opContext)
            .getLatestAspectObjects(
                opContext,
                propertyMap.keySet(),
                Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME));

    if (definitions.size() < propertyMap.size()) {
      String message =
          String.format(
              "Missing property definitions. %s",
              propertyMap.keySet().stream()
                  .filter(k -> !definitions.containsKey(k))
                  .collect(Collectors.toSet()));
      log.error(message);
    }

    propertyMap
        .entrySet()
        .forEach(
            propertyEntry -> {
              Map<String, Aspect> propertyAspects = definitions.get(propertyEntry.getKey());
              Optional<StructuredPropertyDefinition> definition =
                  Optional.ofNullable(propertyAspects)
                      .map(aspects -> aspects.get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME))
                      .map(def -> new StructuredPropertyDefinition(def.data()));

              LogicalValueType logicalValueType =
                  definition
                      .map(StructuredPropertyUtils::getLogicalValueType)
                      .orElse(LogicalValueType.UNKNOWN);
              String fieldName =
                  String.join(
                      ".",
                      List.of(
                          STRUCTURED_PROPERTY_MAPPING_FIELD,
                          toElasticsearchFieldName(
                              propertyEntry.getKey(), definition.orElse(null))));

              if (forDelete) {
                searchDocument.set(fieldName, JsonNodeFactory.instance.nullNode());
              } else {
                ArrayNode arrayNode = JsonNodeFactory.instance.arrayNode();
                int[] omittedOversized = new int[] {0};

                propertyEntry
                    .getValue()
                    .forEach(
                        property ->
                            property
                                .getValues()
                                .forEach(
                                    propertyValue -> {
                                      final Optional<JsonNode> searchValue;
                                      switch (logicalValueType) {
                                        case UNKNOWN:
                                          log.warn(
                                              "Unable to transform UNKNOWN logical value type.");
                                          searchValue = Optional.empty();
                                          break;
                                        case NUMBER:
                                          Double doubleValue =
                                              propertyValue.getDouble() != null
                                                  ? propertyValue.getDouble()
                                                  : Double.valueOf(propertyValue.getString());
                                          searchValue =
                                              Optional.of(
                                                  JsonNodeFactory.instance.numberNode(doubleValue));
                                          break;
                                        default:
                                          if (propertyValue.getString() == null
                                              || propertyValue.getString().isEmpty()) {
                                            searchValue = Optional.empty();
                                          } else if (dropOversizedKeywordValuesFromIndex
                                              && ESUtils.exceedsKeywordMaxBytes(
                                                  propertyValue.getString(), keywordMaxLength)) {
                                            omittedOversized[0]++;
                                            log.warn(
                                                "Omitting structured property {} from the search"
                                                    + " document: value is {} UTF-8 bytes, exceeding"
                                                    + " keywordMaxLength {}",
                                                propertyEntry.getKey(),
                                                propertyValue
                                                    .getString()
                                                    .getBytes(StandardCharsets.UTF_8)
                                                    .length,
                                                keywordMaxLength);
                                            searchValue = Optional.empty();
                                          } else {
                                            searchValue =
                                                Optional.of(
                                                    JsonNodeFactory.instance.textNode(
                                                        propertyValue.getString()));
                                          }
                                          break;
                                      }
                                      searchValue.ifPresent(arrayNode::add);
                                    }));

                if (arrayNode.isEmpty() && omittedOversized[0] > 0) {
                  searchDocument.set(fieldName, JsonNodeFactory.instance.nullNode());
                } else {
                  searchDocument.set(fieldName, arrayNode);
                }
              }
            });
  }

  /** Sets semantic content (embeddings + skip marker) in the search document for vector search. */
  @VisibleForTesting
  void setSemanticContentSearchValue(
      final RecordTemplate aspect, final ObjectNode searchDocument, final Boolean forDelete) {
    if (forDelete || aspect == null) {
      searchDocument.set("embeddings", JsonNodeFactory.instance.nullNode());
      searchDocument.set("skipReason", JsonNodeFactory.instance.nullNode());
      searchDocument.set("skippedAt", JsonNodeFactory.instance.nullNode());
      // V3 stores the entity marker at the document root. A delete has to null it or
      // doc_as_upsert keeps the previous marker.
      if (v3Projection()) {
        searchDocument.set("refreshMarker", JsonNodeFactory.instance.nullNode());
      }
      return;
    }
    try {
      // Direct pass-through - PDL camelCase matches OpenSearch camelCase
      ObjectMapper mapper = new ObjectMapper();
      boolean projectProfileState = v3Projection();
      Object embeddings = aspect.data().get("embeddings");
      // An empty embeddings map (skip marker) must project as an explicit null: under
      // doc_as_upsert an empty object is a merge no-op, so {} could not clear a previous
      // model entry on an embedded -> skipped transition when the diff-mode removal pass
      // is unavailable (e.g. FORCE_INDEXING / restore), leaving the document permanently
      // misclassified as embedded-and-stale.
      if (embeddings instanceof Map && ((Map<?, ?>) embeddings).isEmpty()) {
        searchDocument.set("embeddings", JsonNodeFactory.instance.nullNode());
      } else {
        JsonNode embeddingsNode = mapper.valueToTree(embeddings);
        // The V2 sidecar maps chunks and the source digest only. V3 mappings include the
        // profile state, and the lift step copies whatever this projection wrote.
        if (!projectProfileState) {
          stripProfileControlFields(embeddingsNode);
        }
        searchDocument.set("embeddings", embeddingsNode);
      }
      if (projectProfileState) {
        Object refreshMarker = aspect.data().get("refreshMarker");
        searchDocument.set(
            "refreshMarker",
            refreshMarker != null
                ? mapper.valueToTree(refreshMarker)
                : JsonNodeFactory.instance.nullNode());
      }
      // Skip marker fields are ALWAYS set (value or explicit null): index updates merge via
      // doc_as_upsert, so omitting them after a real embed would leave a previous skip marker
      // in place and misclassify an embedded document as deliberately skipped.
      Object skipReason = aspect.data().get("skipReason");
      searchDocument.set(
          "skipReason",
          skipReason != null
              ? JsonNodeFactory.instance.textNode(skipReason.toString())
              : JsonNodeFactory.instance.nullNode());
      Object skippedAt = aspect.data().get("skippedAt");
      searchDocument.set(
          "skippedAt",
          skippedAt instanceof Number
              ? JsonNodeFactory.instance.numberNode(((Number) skippedAt).longValue())
              : JsonNodeFactory.instance.nullNode());
      log.debug("Set semantic content embeddings in search document");
    } catch (Exception e) {
      log.error("Error transforming SemanticContent aspect to search document", e);
    }
  }

  /**
   * The V2 semantic sidecar maps chunks and sourceTextSha256 only. Control fields stay on the
   * aspect and on the V3 document.
   */
  private static final List<String> PROFILE_CONTROL_FIELDS =
      List.of(
          "vectorState",
          "workState",
          "stateReason",
          "policyVersion",
          "current",
          "refreshMarker",
          "dirty",
          "partial",
          "contentHash",
          "vectorDimension",
          "textVersion");

  private static void stripProfileControlFields(JsonNode embeddingsNode) {
    if (!(embeddingsNode instanceof ObjectNode embeddings)) {
      return;
    }
    embeddings
        .fields()
        .forEachRemaining(
            entry -> {
              if (entry.getValue() instanceof ObjectNode profile) {
                profile.remove(PROFILE_CONTROL_FIELDS);
              }
            });
  }

  public void setSearchableRefValue(
      @Nonnull final OperationContext opContext,
      final SearchableRefFieldSpec searchableRefFieldSpec,
      final List<Object> fieldValues,
      final ObjectNode searchDocument,
      final Boolean forDelete,
      final AuditStamp mclCreatedAuditStamp) {
    String fieldName = searchableRefFieldSpec.getSearchableRefAnnotation().getFieldName();
    FieldType fieldType = searchableRefFieldSpec.getSearchableRefAnnotation().getFieldType();
    boolean isArray = searchableRefFieldSpec.isArray();

    if (forDelete) {
      searchDocument.set(fieldName, JsonNodeFactory.instance.nullNode());
      return;
    }
    int depth = refDepth(searchableRefFieldSpec);
    if (isArray) {
      ArrayNode arrayNode = JsonNodeFactory.instance.arrayNode();
      fieldValues
          .subList(0, Math.min(fieldValues.size(), maxArrayLength))
          .forEach(
              value ->
                  getNodeForRef(opContext, depth, value, fieldType, mclCreatedAuditStamp)
                      .ifPresent(arrayNode::add));
      searchDocument.set(fieldName, arrayNode);
    } else if (!fieldValues.isEmpty()) {
      String finalFieldName = fieldName;
      getNodeForRef(opContext, depth, fieldValues.get(0), fieldType, mclCreatedAuditStamp)
          .ifPresent(node -> searchDocument.set(finalFieldName, node));
    } else {
      searchDocument.set(fieldName, JsonNodeFactory.instance.nullNode());
    }
  }

  /**
   * Depth to walk for this reference. Search V3 leaves a business attribute as the URN on the event
   * unless expansion is enabled, so indexing that reference does not read the attribute.
   */
  private int refDepth(@Nonnull final SearchableRefFieldSpec searchableRefFieldSpec) {
    SearchableRefAnnotation annotation = searchableRefFieldSpec.getSearchableRefAnnotation();
    if (v3Projection()
        && !v3BusinessAttributeExpansionEnabled
        && BUSINESS_ATTRIBUTE_ENTITY_NAME.equals(annotation.getRefType())) {
      return 0;
    }
    return annotation.getDepth();
  }

  private Optional<JsonNode> getNodeForRef(
      @Nonnull OperationContext opContext,
      final int depth,
      final Object fieldValue,
      final FieldType fieldType,
      final AuditStamp auditStamp) {
    EntityRegistry entityRegistry = opContext.getEntityRegistry();
    AspectRetriever aspectRetriever = opContext.getAspectRetriever();

    if (depth == 0) {
      if (fieldValue.toString().isEmpty()) {
        return Optional.empty();
      } else {
        return Optional.of(JsonNodeFactory.instance.textNode(fieldValue.toString()));
      }
    }
    if (fieldType == FieldType.URN) {
      ObjectNode resultNode = JsonNodeFactory.instance.objectNode();
      try {
        Urn eAUrn = EntityUtils.getUrnFromString(fieldValue.toString());
        String entityType = eAUrn.getEntityType();
        String entityKeyAspectName = entityRegistry.getEntitySpec(entityType).getKeyAspectName();
        Optional<Aspect> entityKeyAspect =
            Optional.ofNullable(
                aspectRetriever.getLatestAspectObject(opContext, eAUrn, entityKeyAspectName));
        if (entityKeyAspect.isEmpty()) {
          return Optional.ofNullable(JsonNodeFactory.instance.nullNode());
        }
        resultNode.set("urn", JsonNodeFactory.instance.textNode(fieldValue.toString()));
        EntitySpec entitySpec = entityRegistry.getEntitySpec(entityType);
        for (Map.Entry<String, AspectSpec> mapEntry : entitySpec.getAspectSpecMap().entrySet()) {
          String aspectName = mapEntry.getKey();
          AspectSpec aspectSpec = mapEntry.getValue();
          String aspectClass = aspectSpec.getDataTemplateClass().getCanonicalName();
          if (!Constants.SKIP_REFERENCE_ASPECT.contains(aspectName)) {
            try {
              Aspect aspectDetails =
                  aspectRetriever.getLatestAspectObject(opContext, eAUrn, aspectName);
              DataMap aspectDataMap = aspectDetails.data();
              RecordTemplate aspectRecord =
                  RecordUtils.toRecordTemplate(aspectClass, aspectDataMap);
              // Extract searchable fields and create node using getNodeForSearchable
              final Map<SearchableFieldSpec, List<Object>> extractedSearchableFields =
                  FieldExtractor.extractFields(
                      aspectRecord, aspectSpec.getSearchableFieldSpecs(), maxValueLength);
              for (Map.Entry<SearchableFieldSpec, List<Object>> entry :
                  extractedSearchableFields.entrySet()) {
                SearchableFieldSpec spec = entry.getKey();
                List<Object> value = entry.getValue();
                if (!value.isEmpty()) {
                  setSearchableValue(spec, value, resultNode, false, auditStamp);
                }
              }

              // Extract searchable ref fields and create node using getNodeForRef
              final Map<SearchableRefFieldSpec, List<Object>> extractedSearchableRefFields =
                  FieldExtractor.extractFields(
                      aspectDetails, aspectSpec.getSearchableRefFieldSpecs(), maxValueLength);
              for (Map.Entry<SearchableRefFieldSpec, List<Object>> entry :
                  extractedSearchableRefFields.entrySet()) {
                SearchableRefFieldSpec spec = entry.getKey();
                List<Object> value = entry.getValue();
                String fieldName = spec.getSearchableRefAnnotation().getFieldName();
                boolean isArray = spec.isArray();
                if (!value.isEmpty()) {
                  int newDepth = Math.min(depth - 1, refDepth(spec));
                  if (isArray) {
                    ArrayNode arrayNode = JsonNodeFactory.instance.arrayNode();
                    value
                        .subList(0, Math.min(value.size(), maxArrayLength))
                        .forEach(
                            val ->
                                getNodeForRef(
                                        opContext,
                                        newDepth,
                                        val,
                                        spec.getSearchableRefAnnotation().getFieldType(),
                                        auditStamp)
                                    .ifPresent(arrayNode::add));
                    resultNode.set(fieldName, arrayNode);
                  } else {
                    Optional<JsonNode> node =
                        getNodeForRef(
                            opContext,
                            newDepth,
                            value.get(0),
                            spec.getSearchableRefAnnotation().getFieldType(),
                            auditStamp);
                    if (node.isPresent()) {
                      resultNode.set(fieldName, node.get());
                    }
                  }
                }
              }
            } catch (Exception e) {
              log.error(
                  "Error while fetching aspect details of {} for urn {} : {}",
                  aspectName,
                  eAUrn,
                  e.getMessage());
            }
          }
        }
        return Optional.of(resultNode);
      } catch (Exception e) {
        log.error("Error while processing ref field of urn {} : {}", fieldValue, e.getMessage());
      }
    }
    return Optional.empty();
  }

  private static final Pattern RANK_FEATURE_KEY_SEPARATORS =
      Pattern.compile("[.\\s\\u200b\\ufeff]+", Pattern.UNICODE_CHARACTER_CLASS);

  @Nullable
  private static String indexableRankFeatureKey(@Nonnull String rawTerm) {
    String feature =
        RANK_FEATURE_KEY_SEPARATORS
            .matcher(rawTerm.strip())
            .replaceAll(" ")
            .strip()
            .toLowerCase(Locale.ROOT);
    if (feature.isEmpty()
        || feature.getBytes(StandardCharsets.UTF_8).length > ESUtils.KEYWORD_MAXLENGTH) {
      return null;
    }
    return feature;
  }

  private static boolean isIndexableRankFeatureWeight(@Nonnull String rawWeight) {
    try {
      float weight = Float.parseFloat(rawWeight);
      return Float.isFinite(weight) && weight >= Float.MIN_NORMAL;
    } catch (NumberFormatException e) {
      return false;
    }
  }
}
