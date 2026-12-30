package com.linkedin.metadata.search.elasticsearch.index.entity.v3;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.SearchableRefFieldSpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder.IndexMapping;
import com.linkedin.metadata.search.utils.ESUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Registry-wide invariant checks for Search V3 {@code @Searchable} annotations.
 *
 * <p>Validates the full entity registry against the Search V3 annotation rules (R1–R4, R7–R8, C1)
 * and confirms that both {@link SearchFieldResolver} and {@link MultiEntityMappingsBuilder} build
 * cleanly for all searchable entities. Known pre-existing exceptions are tracked in {@code
 * search/v3/annotation-allowlist.json} (and {@code search/v3/annotation-allowlist-cloud.json} when
 * present on the classpath).
 */
public class SearchAnnotationRegistryTest {

  private static final String OSS_ALLOWLIST_RESOURCE = "search/v3/annotation-allowlist.json";
  private static final String CLOUD_ALLOWLIST_RESOURCE =
      "search/v3/annotation-allowlist-cloud.json";

  private static final String RULE_R1 = "R1_URN_WITHOUT_MAPPING";
  private static final String RULE_R2 = "R2_UNLABELLED_URN_QUERY_BY_DEFAULT";
  private static final String RULE_R3 = "R3_MIXED_URN_AND_NON_URN";
  private static final String RULE_C1 = "C1_COPY_TO_OTHER";
  private static final String RULE_R4 = "R4_ENUM_FULL_TEXT";
  private static final String RULE_R7 = "R7_UNFILLED_SHARED_LABEL";
  private static final String RULE_R8 = "R8_ANNOTATION_PATH_MISMATCH";

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private OperationContext registryContext;
  private EntityRegistry entityRegistry;
  private List<EntitySpec> searchableEntities;
  private Map<String, Map<String, String>> allowlist;

  @BeforeClass
  public void setUp() throws IOException {
    registryContext = TestOperationContexts.systemContextNoSearchAuthorization();
    entityRegistry = registryContext.getEntityRegistry();
    searchableEntities = V3SearchFields.searchableEntitySpecs(entityRegistry);
    allowlist = loadAllowlists();
  }

  /** R1, R3: SearchFieldResolver and MultiEntityMappingsBuilder build cleanly for all entities. */
  @Test
  public void testResolverAndMappingsBuildCleanly() throws IOException {
    V3SearchFields.validateFullUrnSiblings(searchableEntities);
    SearchFieldResolver resolver = new SearchFieldResolver(searchableEntities);
    assertNotNull(resolver);

    Collection<IndexMapping> indexMappings = buildV3IndexMappings();
    assertTrue(!indexMappings.isEmpty(), "Expected at least one V3 index mapping");
  }

  /** R1: Every V3-searchable URN-typed field must have a URN mapping. */
  @Test
  public void testUrnFieldsHaveUrnMapping() {
    Map<String, String> violations = new TreeMap<>();
    for (AspectSpec aspect : uniqueSearchableAspects()) {
      for (SearchableFieldSpec fieldSpec : aspect.getSearchableFieldSpecs()) {
        SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
        if (!annotation.isV3Searchable()) {
          continue;
        }
        if (isUrnPdlField(aspect, fieldSpec.getPath())
            && !V3SearchFields.contributesParsedUrn(fieldSpec)) {
          String key = aspect.getName() + "." + formatPath(fieldSpec.getPath());
          violations.put(
              key,
              "URN field '"
                  + annotation.getFieldName()
                  + "' has fieldType="
                  + annotation.getFieldType()
                  + " and no V3 URN mapping");
        }
      }
    }
    assertMatchesAllowlist(RULE_R1, violations);
  }

  /** R2: An unlabelled URN must not set v3.queryByDefault=true without v3.copyToOther=true. */
  @Test
  public void testUnlabelledUrnsDoNotSetQueryByDefaultWithoutCopyToOther() {
    Map<String, String> violations = new TreeMap<>();
    for (AspectSpec aspect : uniqueSearchableAspects()) {
      for (SearchableFieldSpec fieldSpec : aspect.getSearchableFieldSpecs()) {
        SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
        if (!annotation.isV3Searchable()) {
          continue;
        }
        SearchableAnnotation resolved = annotation.resolvedForV3();
        boolean isUrn =
            V3SearchFields.contributesParsedUrn(fieldSpec)
                || isUrnPdlField(aspect, fieldSpec.getPath());
        if (isUrn
            && resolved.indexedFieldName().isEmpty()
            && resolved.isQueryByDefault()
            && !resolved.isCopyToOther()) {
          String key = aspect.getName() + "." + formatPath(fieldSpec.getPath());
          violations.put(
              key,
              "Unlabelled URN field '"
                  + resolved.getFieldName()
                  + "' sets v3.queryByDefault=true without v3.copyToOther=true");
        }
      }
    }
    assertMatchesAllowlist(RULE_R2, violations);
  }

  /** R3: One field name must not mix URN and non-URN V3 mappings across the registry. */
  @Test
  public void testNoFieldNameMixesUrnAndNonUrnTypes() {
    Map<String, Set<String>> urnSources = new HashMap<>();
    Map<String, Set<String>> nonUrnSources = new HashMap<>();

    for (AspectSpec aspect : uniqueSearchableAspects()) {
      for (SearchableFieldSpec fieldSpec : aspect.getSearchableFieldSpecs()) {
        SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
        if (!annotation.isV3Searchable()) {
          continue;
        }
        SearchableAnnotation resolved = annotation.resolvedForV3();
        String fieldName = resolved.getFieldName();
        String sourceDesc = aspect.getName() + "." + formatPath(fieldSpec.getPath());
        if (V3SearchFields.contributesParsedUrn(fieldSpec)) {
          urnSources.computeIfAbsent(fieldName, k -> new TreeSet<>()).add(sourceDesc);
        } else {
          nonUrnSources.computeIfAbsent(fieldName, k -> new TreeSet<>()).add(sourceDesc);
        }
      }
    }

    Map<String, String> violations = new TreeMap<>();
    for (String fieldName : urnSources.keySet()) {
      if (nonUrnSources.containsKey(fieldName)) {
        violations.put(
            fieldName,
            "Mixes URN sources "
                + urnSources.get(fieldName)
                + " with non-URN sources "
                + nonUrnSources.get(fieldName));
      }
    }
    assertMatchesAllowlist(RULE_R3, violations);
  }

  /**
   * C1: No root field may copy into {@code other}, and no aspect field may copy into {@code other}
   * without opting in (via {@code v3.copyToOther: true}, unlabelled string {@code
   * v3.queryByDefault: true}, or {@code @SearchableRef}).
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testCopyToOtherOnlyFromOptedInAspectFields() throws IOException {
    Map<String, Set<String>> allowedOtherSourcesByAspect = computeAllowedOtherSourcesByAspect();
    Map<String, String> violations = new TreeMap<>();

    for (IndexMapping indexMapping : buildV3IndexMappings()) {
      Map<String, Object> properties =
          (Map<String, Object>) indexMapping.getMappings().get(ESUtils.PROPERTIES);
      if (properties == null) {
        continue;
      }

      for (Map.Entry<String, Object> rootEntry : properties.entrySet()) {
        String rootField = rootEntry.getKey();
        if ("_aspects".equals(rootField)) {
          continue;
        }
        if (rootEntry.getValue() instanceof Map<?, ?> fieldMap
            && hasCopyToTarget(fieldMap, V3SearchFields.OTHER)) {
          violations.put(
              "root." + rootField,
              "Root field '" + rootField + "' copies into '" + V3SearchFields.OTHER + "'");
        }
      }

      Object aspectsObj = properties.get("_aspects");
      if (!(aspectsObj instanceof Map<?, ?> aspectsMap)) {
        continue;
      }
      Object aspectPropsObj = aspectsMap.get(ESUtils.PROPERTIES);
      if (!(aspectPropsObj instanceof Map<?, ?> aspectProps)) {
        continue;
      }
      for (Map.Entry<?, ?> aspectEntry : aspectProps.entrySet()) {
        String aspectName = String.valueOf(aspectEntry.getKey());
        if (!(aspectEntry.getValue() instanceof Map<?, ?> aspectMap)) {
          continue;
        }
        Object fieldPropsObj = aspectMap.get(ESUtils.PROPERTIES);
        if (!(fieldPropsObj instanceof Map<?, ?> fieldProps)) {
          continue;
        }
        Set<String> allowedFields =
            allowedOtherSourcesByAspect.getOrDefault(aspectName, Collections.emptySet());
        for (Map.Entry<?, ?> fieldEntry : fieldProps.entrySet()) {
          String fieldName = String.valueOf(fieldEntry.getKey());
          if (fieldEntry.getValue() instanceof Map<?, ?> fieldMap
              && hasCopyToTarget(fieldMap, V3SearchFields.OTHER)
              && !allowedFields.contains(fieldName)) {
            violations.put(
                aspectName + "." + fieldName,
                "Aspect field '_aspects."
                    + aspectName
                    + "."
                    + fieldName
                    + "' copies into '"
                    + V3SearchFields.OTHER
                    + "' without opting in");
          }
        }
      }
    }

    assertMatchesAllowlist(RULE_C1, violations);
  }

  /** R4: Enum fields must not set v3.queryByDefault=true or v3.copyToOther=true. */
  @Test
  public void testEnumsDoNotOptIntoFullText() {
    Map<String, String> violations = new TreeMap<>();
    for (AspectSpec aspect : uniqueSearchableAspects()) {
      for (SearchableFieldSpec fieldSpec : aspect.getSearchableFieldSpecs()) {
        SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
        if (!annotation.isV3Searchable()) {
          continue;
        }
        if (fieldSpec.getPegasusSchema().getDereferencedType() != DataSchema.Type.ENUM) {
          continue;
        }
        boolean qbd = annotation.getV3QueryByDefault().orElse(false);
        boolean copyToOther = annotation.isCopyToOther();
        if (qbd || copyToOther) {
          String key = aspect.getName() + "." + formatPath(fieldSpec.getPath());
          violations.put(
              key,
              "Enum field '"
                  + annotation.getFieldName()
                  + "' sets v3.queryByDefault="
                  + qbd
                  + ", v3.copyToOther="
                  + copyToOther);
        }
      }
    }
    assertMatchesAllowlist(RULE_R4, violations);
  }

  /**
   * R7: A V3-enabled field must not have a fieldName that resolves to a shared search label that
   * its own entity never populates.
   */
  @Test
  public void testNoFieldShadowedByUnfilledSharedLabel() {
    Set<String> allLabels = new LinkedHashSet<>();
    for (EntitySpec entity : searchableEntities) {
      for (AspectSpec aspect : entity.getAspectSpecs()) {
        for (SearchableFieldSpec spec : aspect.getSearchableFieldSpecs()) {
          SearchableAnnotation annotation = spec.getSearchableAnnotation();
          if (!annotation.isV3Searchable()) {
            continue;
          }
          annotation.resolvedForV3().indexedFieldName().ifPresent(allLabels::add);
        }
      }
    }

    SearchFieldResolver resolver = new SearchFieldResolver(searchableEntities);
    Set<SearchableFieldSpec> entityNameFallbacks =
        V3SearchFields.entityNameFallbacks(searchableEntities);

    Map<String, String> violations = new TreeMap<>();
    for (EntitySpec entity : searchableEntities) {
      Set<String> entityLabels = new HashSet<>();
      for (AspectSpec aspect : entity.getAspectSpecs()) {
        for (SearchableFieldSpec spec : aspect.getSearchableFieldSpecs()) {
          SearchableAnnotation annotation = spec.getSearchableAnnotation();
          if (!annotation.isV3Searchable()) {
            continue;
          }
          annotation.resolvedForV3().indexedFieldName().ifPresent(entityLabels::add);
          if (entityNameFallbacks.contains(spec)) {
            entityLabels.add(V3SearchFields.ENTITY_NAME);
          }
        }
      }

      for (AspectSpec aspect : entity.getAspectSpecs()) {
        for (SearchableFieldSpec spec : aspect.getSearchableFieldSpecs()) {
          SearchableAnnotation annotation = spec.getSearchableAnnotation();
          if (!annotation.isV3Searchable()) {
            continue;
          }
          SearchableAnnotation resolved = annotation.resolvedForV3();
          if (resolved.indexedFieldName().isPresent()) {
            continue;
          }
          String fieldName = resolved.getFieldName();
          Optional<String> targetPath = resolveSharedTargetPath(resolver, fieldName);
          if (targetPath.isPresent()
              && allLabels.contains(targetPath.get())
              && !entityLabels.contains(targetPath.get())) {
            String key = entity.getName() + "." + aspect.getName() + "." + fieldName;
            violations.put(
                key,
                "Field '"
                    + fieldName
                    + "' on entity '"
                    + entity.getName()
                    + "' ("
                    + aspect.getName()
                    + ") resolves to shared searchLabel '"
                    + targetPath.get()
                    + "' that this entity never populates");
          }
        }
      }
    }
    assertMatchesAllowlist(RULE_R7, violations);
  }

  /** R8: Path-keyed @Searchable annotations must match the actual Pegasus field schema shape. */
  @Test
  public void testAnnotationPathsMatchFieldShape() {
    Map<String, String> violations = new TreeMap<>();
    for (AspectSpec aspect : uniqueSearchableAspects()) {
      RecordDataSchema aspectSchema = aspect.getPegasusSchema();
      if (aspectSchema == null) {
        continue;
      }
      validateRecordAnnotationPaths(
          aspect.getName(), "", aspectSchema, new HashSet<>(), violations);
    }
    assertMatchesAllowlist(RULE_R8, violations);
  }

  private void validateRecordAnnotationPaths(
      String aspectName,
      String prefix,
      RecordDataSchema recordSchema,
      Set<String> visitedRecords,
      Map<String, String> violations) {
    if (!visitedRecords.add(recordSchema.getFullName())) {
      return;
    }
    for (RecordDataSchema.Field field : recordSchema.getFields()) {
      String fieldPath = prefix.isEmpty() ? field.getName() : prefix + "." + field.getName();
      Object searchableObj = field.getProperties().get(SearchableAnnotation.ANNOTATION_NAME);
      if (searchableObj instanceof Map<?, ?> annotationMap) {
        for (Object rawKey : annotationMap.keySet()) {
          String key = String.valueOf(rawKey);
          if (!key.startsWith("/")) {
            continue;
          }
          Optional<String> mismatch = validatePathAgainstSchema(field.getType(), key);
          if (mismatch.isPresent()) {
            String violationKey = aspectName + "." + fieldPath + ":" + key;
            violations.put(violationKey, mismatch.get());
          }
        }
      }

      DataSchema deref = unwrapOptionalUnion(field.getType()).getDereferencedDataSchema();
      if (deref instanceof RecordDataSchema nestedRecord) {
        validateRecordAnnotationPaths(
            aspectName, fieldPath, nestedRecord, new HashSet<>(visitedRecords), violations);
      } else if (deref instanceof ArrayDataSchema arraySchema) {
        DataSchema itemSchema =
            unwrapOptionalUnion(arraySchema.getItems()).getDereferencedDataSchema();
        if (itemSchema instanceof RecordDataSchema itemRecord) {
          validateRecordAnnotationPaths(
              aspectName, fieldPath + "[*]", itemRecord, new HashSet<>(visitedRecords), violations);
        }
      } else if (deref instanceof MapDataSchema mapSchema) {
        DataSchema valSchema =
            unwrapOptionalUnion(mapSchema.getValues()).getDereferencedDataSchema();
        if (valSchema instanceof RecordDataSchema valRecord) {
          validateRecordAnnotationPaths(
              aspectName, fieldPath + "{*}", valRecord, new HashSet<>(visitedRecords), violations);
        }
      } else if (deref instanceof UnionDataSchema unionSchema) {
        for (UnionDataSchema.Member member : unionSchema.getMembers()) {
          DataSchema memberDeref = member.getType().getDereferencedDataSchema();
          if (memberDeref instanceof RecordDataSchema memberRecord) {
            validateRecordAnnotationPaths(
                aspectName,
                fieldPath + "<" + memberRecord.getName() + ">",
                memberRecord,
                new HashSet<>(visitedRecords),
                violations);
          }
        }
      }
    }
  }

  private Optional<String> validatePathAgainstSchema(DataSchema rootSchema, String path) {
    String trimmed = path.startsWith("/") ? path.substring(1) : path;
    if (trimmed.isEmpty()) {
      return Optional.of("Empty path key '" + path + "'");
    }
    String[] segments = trimmed.split("/");
    DataSchema current = rootSchema;
    for (int i = 0; i < segments.length; i++) {
      String seg = segments[i];
      current = unwrapOptionalUnion(current).getDereferencedDataSchema();
      if ("*".equals(seg)) {
        if (current instanceof ArrayDataSchema arraySchema) {
          current = arraySchema.getItems();
        } else if (current instanceof MapDataSchema mapSchema) {
          current = mapSchema.getValues();
        } else {
          return Optional.of(
              "Path '"
                  + path
                  + "' uses wildcard '*' at segment "
                  + i
                  + " against non-array/non-map schema type "
                  + current.getType());
        }
      } else if ("$key".equals(seg) && current instanceof MapDataSchema mapSchema) {
        current = mapSchema.getKey();
      } else if (current instanceof RecordDataSchema recordSchema) {
        RecordDataSchema.Field child = recordSchema.getField(seg);
        if (child == null) {
          return Optional.of(
              "Path '"
                  + path
                  + "' references missing field '"
                  + seg
                  + "' on record "
                  + recordSchema.getFullName());
        }
        current = child.getType();
      } else if (current instanceof UnionDataSchema unionSchema) {
        DataSchema matched = null;
        for (UnionDataSchema.Member member : unionSchema.getMembers()) {
          if (seg.equals(member.getUnionMemberKey())) {
            matched = member.getType();
            break;
          }
        }
        if (matched == null) {
          return Optional.of(
              "Path '"
                  + path
                  + "' references missing union member '"
                  + seg
                  + "' on union "
                  + unionSchema);
        }
        current = matched;
      } else {
        return Optional.of(
            "Path '"
                + path
                + "' traverses segment '"
                + seg
                + "' into non-record schema type "
                + current.getType());
      }
    }
    return Optional.empty();
  }

  private Collection<IndexMapping> buildV3IndexMappings() throws IOException {
    EntityIndexConfiguration mockConfig = mock(EntityIndexConfiguration.class);
    EntityIndexVersionConfiguration mockV3Config = mock(EntityIndexVersionConfiguration.class);
    when(mockV3Config.isEnabled()).thenReturn(true);
    when(mockV3Config.getMappingConfig()).thenReturn(null);
    when(mockConfig.getV3()).thenReturn(mockV3Config);

    MultiEntityMappingsBuilder builder =
        new MultiEntityMappingsBuilder(
            mockConfig, null, ESUtils.KEYWORD_MAXLENGTH, List.of(), false);
    return builder.getIndexMappings(registryContext);
  }

  private Map<String, Set<String>> computeAllowedOtherSourcesByAspect() {
    Map<String, Set<String>> allowed = new HashMap<>();
    Set<SearchableFieldSpec> entityNameFallbacks =
        V3SearchFields.entityNameFallbacks(searchableEntities);

    for (AspectSpec aspect : uniqueSearchableAspects()) {
      Set<String> aspectAllowed = allowed.computeIfAbsent(aspect.getName(), k -> new HashSet<>());
      for (SearchableFieldSpec fieldSpec : aspect.getSearchableFieldSpecs()) {
        SearchableAnnotation annotation = fieldSpec.getSearchableAnnotation();
        if (!annotation.isV3Searchable()) {
          continue;
        }
        SearchableAnnotation resolved = annotation.resolvedForV3();
        boolean isUrn = V3SearchFields.contributesParsedUrn(fieldSpec);
        boolean optedIn =
            resolved.isCopyToOther()
                || (resolved.indexedFieldName().isEmpty()
                    && resolved.isQueryByDefault()
                    && !isUrn
                    && !entityNameFallbacks.contains(fieldSpec));
        if (optedIn) {
          String fieldName = resolved.getFieldName();
          if (isUrn) {
            aspectAllowed.add(V3SearchFields.parsedUrnField(fieldName));
          } else {
            aspectAllowed.add(fieldName);
          }
        }
      }
      if (aspect.getSearchableRefFieldSpecs() != null) {
        for (SearchableRefFieldSpec refSpec : aspect.getSearchableRefFieldSpecs()) {
          aspectAllowed.add(refSpec.getSearchableRefAnnotation().getFieldName());
        }
      }
    }
    return allowed;
  }

  private List<AspectSpec> uniqueSearchableAspects() {
    Map<String, AspectSpec> byName = new LinkedHashMap<>();
    for (EntitySpec entity : searchableEntities) {
      for (AspectSpec aspect : entity.getAspectSpecs()) {
        byName.putIfAbsent(aspect.getName(), aspect);
      }
    }
    return new ArrayList<>(byName.values());
  }

  private static Optional<String> resolveSharedTargetPath(
      SearchFieldResolver resolver, String fieldName) {
    for (SearchFieldResolver.Intent intent :
        List.of(
            SearchFieldResolver.Intent.FILTER,
            SearchFieldResolver.Intent.SORT,
            SearchFieldResolver.Intent.FACET,
            SearchFieldResolver.Intent.RANGE,
            SearchFieldResolver.Intent.CONTAIN,
            SearchFieldResolver.Intent.FULL_TEXT)) {
      if (resolver.supports(fieldName, intent)) {
        return Optional.of(resolver.resolve(fieldName, intent).getPath());
      }
    }
    return Optional.empty();
  }

  private static boolean hasCopyToTarget(Map<?, ?> fieldMap, String target) {
    Object copyTo = fieldMap.get(ESUtils.COPY_TO);
    if (copyTo instanceof Collection<?> col) {
      return col.stream().map(String::valueOf).anyMatch(target::equals);
    }
    return target.equals(copyTo);
  }

  private static String formatPath(PathSpec path) {
    return String.join("/", path.getPathComponents());
  }

  private static boolean isUrnPdlField(AspectSpec aspect, PathSpec pathSpec) {
    DataSchema resolved = resolveSchemaAlongPath(aspect.getPegasusSchema(), pathSpec);
    if (resolved == null) {
      return false;
    }
    return isUrnTyperef(resolved);
  }

  private static DataSchema resolveSchemaAlongPath(RecordDataSchema root, PathSpec pathSpec) {
    if (root == null) {
      return null;
    }
    DataSchema current = root;
    for (String component : pathSpec.getPathComponents()) {
      current = unwrapOptionalUnion(current);
      if (current instanceof TyperefDataSchema) {
        current = current.getDereferencedDataSchema();
      }
      if ("*".equals(component)) {
        if (current instanceof ArrayDataSchema arraySchema) {
          current = arraySchema.getItems();
        } else if (current instanceof MapDataSchema mapSchema) {
          current = mapSchema.getValues();
        } else {
          return null;
        }
      } else if (current instanceof RecordDataSchema recordSchema) {
        RecordDataSchema.Field field = recordSchema.getField(component);
        if (field == null) {
          return null;
        }
        current = field.getType();
      } else if (current instanceof UnionDataSchema unionSchema) {
        DataSchema matched = null;
        for (UnionDataSchema.Member member : unionSchema.getMembers()) {
          if (component.equals(member.getUnionMemberKey())) {
            matched = member.getType();
            break;
          }
        }
        if (matched == null) {
          return null;
        }
        current = matched;
      } else {
        return null;
      }
    }
    return unwrapOptionalUnion(current);
  }

  private static DataSchema unwrapOptionalUnion(DataSchema schema) {
    if (schema instanceof UnionDataSchema unionSchema) {
      List<UnionDataSchema.Member> nonNull =
          unionSchema.getMembers().stream()
              .filter(m -> m.getType().getType() != DataSchema.Type.NULL)
              .collect(Collectors.toList());
      if (nonNull.size() == 1) {
        return nonNull.get(0).getType();
      }
    }
    return schema;
  }

  private static boolean isUrnTyperef(DataSchema schema) {
    DataSchema current = unwrapOptionalUnion(schema);
    while (current instanceof TyperefDataSchema typeref) {
      Object javaProps = typeref.getProperties().get("java");
      if (javaProps instanceof DataMap javaMap) {
        Object cls = javaMap.get("class");
        if (cls != null && cls.toString().startsWith("com.linkedin.common.urn.")) {
          return true;
        }
      }
      String fullName = typeref.getFullName();
      if ("com.linkedin.common.Urn".equals(fullName)
          || (fullName != null
              && fullName.startsWith("com.linkedin.common.")
              && fullName.endsWith("Urn"))) {
        return true;
      }
      current = typeref.getRef();
    }
    return false;
  }

  private Map<String, Map<String, String>> loadAllowlists() throws IOException {
    Map<String, Map<String, String>> combined = new LinkedHashMap<>();
    loadAllowlistResource(OSS_ALLOWLIST_RESOURCE, true, combined);
    loadAllowlistResource(CLOUD_ALLOWLIST_RESOURCE, false, combined);
    return combined;
  }

  private void loadAllowlistResource(
      String resourcePath, boolean required, Map<String, Map<String, String>> into)
      throws IOException {
    try (InputStream is =
        SearchAnnotationRegistryTest.class.getClassLoader().getResourceAsStream(resourcePath)) {
      if (is == null) {
        if (required) {
          throw new IOException("Required allowlist resource not found: " + resourcePath);
        }
        return;
      }
      Map<String, Map<String, String>> parsed =
          MAPPER.readValue(is, new TypeReference<Map<String, Map<String, String>>>() {});
      for (Map.Entry<String, Map<String, String>> entry : parsed.entrySet()) {
        into.computeIfAbsent(entry.getKey(), k -> new LinkedHashMap<>()).putAll(entry.getValue());
      }
    }
  }

  private void assertMatchesAllowlist(String rule, Map<String, String> actualViolations) {
    Map<String, String> allowed = allowlist.getOrDefault(rule, Collections.emptyMap());

    List<String> unexpected = new ArrayList<>();
    for (Map.Entry<String, String> entry : actualViolations.entrySet()) {
      if (!allowed.containsKey(entry.getKey())) {
        unexpected.add("  " + entry.getKey() + " -> " + entry.getValue());
      }
    }

    List<String> stale = new ArrayList<>();
    for (String allowedKey : allowed.keySet()) {
      if (!actualViolations.containsKey(allowedKey)) {
        stale.add("  " + allowedKey);
      }
    }

    if (!unexpected.isEmpty() || !stale.isEmpty()) {
      StringBuilder message = new StringBuilder("Rule " + rule + " check failed:\n");
      if (!unexpected.isEmpty()) {
        message
            .append("Unexpected violations (")
            .append(unexpected.size())
            .append("):\n")
            .append(String.join("\n", unexpected))
            .append("\n");
      }
      if (!stale.isEmpty()) {
        message
            .append("Stale allowlist entries (no longer violated, remove from allowlist) (")
            .append(stale.size())
            .append("):\n")
            .append(String.join("\n", stale))
            .append("\n");
      }
      fail(message.toString());
    }
  }
}
