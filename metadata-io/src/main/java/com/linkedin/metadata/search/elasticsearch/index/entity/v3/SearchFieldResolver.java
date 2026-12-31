package com.linkedin.metadata.search.elasticsearch.index.entity.v3;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.annotation.v3.FieldMapping;
import com.linkedin.metadata.models.annotation.v3.FieldMapping.Type;
import com.linkedin.metadata.search.utils.ESUtils;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;

/**
 * Resolves API field names to the representations Search V3 actually maps.
 *
 * <p>The resolver is immutable and built once with a cached request handler. It deliberately uses
 * registry annotations rather than inspecting live engine mappings, so query construction and
 * mapping generation follow the same contract.
 */
public final class SearchFieldResolver {

  public enum Intent {
    FILTER,
    FACET,
    SORT,
    RANGE,
    EXACT,
    FULL_TEXT,
    CONTAIN
  }

  private final Map<String, Field> fields;
  private final Map<String, Field> exactSourceFields;
  private final Set<String> sharedHasValues;
  private final Set<String> fieldPathFields;

  /**
   * For each label, whether a source is a URN. A key equal to the label is every source of that
   * label.
   */
  private final Map<String, Map<String, Boolean>> labelSourceIsUrn;

  private final Collection<EntitySpec> entitySpecs;

  public SearchFieldResolver(@Nonnull Collection<EntitySpec> entitySpecs) {
    this.entitySpecs = List.copyOf(entitySpecs);
    Map<String, MutableField> byName = new LinkedHashMap<>();
    Map<String, MutableField> sources = new LinkedHashMap<>();
    Map<String, List<SearchableFieldSpec>> byLabel = new LinkedHashMap<>();
    Map<String, List<String>> labelContributors = new LinkedHashMap<>();
    Map<String, List<SearchableFieldSpec>> leafLabels = new LinkedHashMap<>();
    Map<String, List<String>> leafLabelContributors = new LinkedHashMap<>();
    Set<String> sharedHasValuesNames = new LinkedHashSet<>();
    Set<String> fieldPathFieldNames = new LinkedHashSet<>();
    Map<String, String> directHasValues = new LinkedHashMap<>();
    Set<String> splitSourceNames = new LinkedHashSet<>();
    Map<String, MutableField> aliasedTo = new LinkedHashMap<>();

    for (EntitySpec entity : entitySpecs) {
      List<AspectSpec> aspects = entity.getAspectSpecs();
      if (aspects == null || aspects.isEmpty()) {
        // Specs built without aspects, including resolver tests, expose fields directly.
        for (SearchableFieldSpec spec : entity.getSearchableFieldSpecs()) {
          indexSearchableField(
              entity,
              null,
              spec,
              byName,
              sources,
              byLabel,
              labelContributors,
              leafLabels,
              leafLabelContributors,
              sharedHasValuesNames,
              fieldPathFieldNames,
              directHasValues);
        }
      } else {
        for (AspectSpec aspect : aspects) {
          for (SearchableFieldSpec spec : aspect.getSearchableFieldSpecs()) {
            indexSearchableField(
                entity,
                aspect,
                spec,
                byName,
                sources,
                byLabel,
                labelContributors,
                leafLabels,
                leafLabelContributors,
                sharedHasValuesNames,
                fieldPathFieldNames,
                directHasValues);
          }
        }
      }
    }

    byLabel.forEach(
        (label, contributors) -> {
          List<List<FieldMapping>> mappings =
              contributors.stream().map(V3SearchFields::labelMappings).toList();
          FieldMapping.Resolved resolved = FieldMapping.union(label, mappings);
          // A renamed source can be registered under this label's name before the label itself.
          // That alias must not become the label: quoted name search would read id.text.
          MutableField existing = byName.get(label);
          MutableField field =
              existing != null && label.equals(existing.path) ? existing : new MutableField(label);
          byName.put(label, field);
          field.addRoot(
              resolved.getRoot(),
              "indexedField="
                  + label
                  + " "
                  + resolved.getRoot().getType()
                  + " index="
                  + resolved.getRoot().isIndex()
                  + " docValues="
                  + resolved.getRoot().isDocValues()
                  + " ["
                  + String.join("; ", labelContributors.getOrDefault(label, List.of()))
                  + "]");
          resolved.getSubfields().forEach(field::addSubfield);
          contributors.stream()
              .map(SearchableFieldSpec::getSearchableAnnotation)
              .map(SearchableAnnotation::resolvedForV3)
              .forEach(
                  annotation -> {
                    field.addSource(annotation.getFieldName());
                    labelHasValues(annotation).ifPresent(field::setHasValues);
                    aliasSource(
                        byName,
                        sources,
                        aliasedTo,
                        splitSourceNames,
                        byLabel.keySet(),
                        annotation.getFieldName(),
                        field);
                    Optional.ofNullable(annotation.getFieldNameAliases())
                        .orElse(List.of())
                        .forEach(
                            alias ->
                                aliasSource(
                                    byName,
                                    sources,
                                    aliasedTo,
                                    splitSourceNames,
                                    byLabel.keySet(),
                                    alias,
                                    field));
                  });
        });

    leafLabels.forEach(
        (leafLabel, contributors) -> {
          List<List<FieldMapping>> mappings =
              contributors.stream().map(V3SearchFields::labelMappings).toList();
          FieldMapping.Resolved resolved = FieldMapping.union(leafLabel, mappings);
          MutableField existing = byName.get(leafLabel);
          MutableField field =
              existing != null && leafLabel.equals(existing.path)
                  ? existing
                  : new MutableField(leafLabel);
          byName.put(leafLabel, field);
          field.addRoot(
              resolved.getRoot(),
              "indexedField="
                  + leafLabel
                  + " "
                  + resolved.getRoot().getType()
                  + " index="
                  + resolved.getRoot().isIndex()
                  + " docValues="
                  + resolved.getRoot().isDocValues()
                  + " ["
                  + String.join("; ", leafLabelContributors.getOrDefault(leafLabel, List.of()))
                  + "]");
          resolved.getSubfields().forEach(field::addSubfield);
          contributors.stream()
              .map(SearchableFieldSpec::getSearchableAnnotation)
              .map(SearchableAnnotation::resolvedForV3)
              .filter(SearchableAnnotation::isV3Lowercase)
              .forEach(
                  annotation ->
                      field.setLowercase(
                          true,
                          "fieldPath leaf " + annotation.getFieldName() + " -> " + leafLabel));
        });

    for (String field : MappingConstants.SYSTEM_KEYWORD_FIELDS) {
      if (!byName.containsKey(field)) {
        MutableField direct = new MutableField(field);
        direct.addRoot(FieldMapping.root(Type.URN), "system keyword " + field);
        byName.put(field, direct);
      }
    }
    if (!byName.containsKey(MappingConstants.SYSTEM_CREATED_ACTOR_FIELD)) {
      MutableField creator = new MutableField(MappingConstants.SYSTEM_CREATED_ACTOR_FIELD);
      creator.addRoot(
          FieldMapping.root(Type.KEYWORD),
          "system created actor " + MappingConstants.SYSTEM_CREATED_ACTOR_FIELD);
      byName.put(MappingConstants.SYSTEM_CREATED_ACTOR_FIELD, creator);
    }
    registerSystemTime(byName, MappingConstants.SYSTEM_CREATED_TIME_FIELD);
    registerSystemTime(byName, MappingConstants.SYSTEM_MODIFIED_TIME_FIELD);
    parsedKeywordPaths(entitySpecs)
        .forEach(
            (name, paths) -> {
              MutableField field =
                  byName.computeIfAbsent(
                      name,
                      key -> {
                        MutableField created = new MutableField(key);
                        created.addRoot(
                            FieldMapping.root(Type.KEYWORD, false, false), "parsed keyword " + key);
                        created.addSubfield(FieldMapping.subfield(V3SearchFields.TEXT, Type.TEXT));
                        created.addSubfield(
                            FieldMapping.subfield(V3SearchFields.STEMMED, Type.STEMMED));
                        return created;
                      });
              field.parsedExactPaths.addAll(paths);
              if (V3SearchFields.isParsedKeywordLabel(name, entitySpecs)) {
                field.parsedKeywordLabel = true;
                if (V3SearchFields.urnRootHasAnalyzers(name, entitySpecs)) {
                  field.addSubfield(FieldMapping.subfield(V3SearchFields.TEXT, Type.TEXT));
                  field.addSubfield(FieldMapping.subfield(V3SearchFields.STEMMED, Type.STEMMED));
                }
              } else if (V3SearchFields.dedicatedParsedNameRoot(name, entitySpecs)) {
                field.fullUrnOnly = true;
              }
            });

    Map<String, Field> resolved = new LinkedHashMap<>();
    byName.forEach((name, field) -> resolved.put(name, field.toField()));
    fields = Collections.unmodifiableMap(resolved);
    Map<String, Field> exactSources = new LinkedHashMap<>();
    // One grouping for the whole registry. The entity-spec overload regroups every field per call.
    Map<String, List<SearchableFieldSpec>> rootSources =
        V3SearchFields.rootSourceFieldSpecs(entitySpecs);
    sources.forEach(
        (name, field) -> {
          if (!V3SearchFields.omitsSourceRoot(name, rootSources.get(name))) {
            exactSources.put(name, field.toField());
          }
        });
    exactSourceFields = Collections.unmodifiableMap(exactSources);
    directHasValues.keySet().stream()
        .filter(sharedHasValuesNames::contains)
        .findFirst()
        .ifPresent(
            name -> {
              throw new IllegalArgumentException(
                  "Search V3 has-field '"
                      + name
                      + "' is written directly by '"
                      + directHasValues.get(name)
                      + "' and shared by a searchLabel. A shared boolean stores only true, so one"
                      + " name cannot be both.");
            });
    sharedHasValues = Set.copyOf(sharedHasValuesNames);
    fieldPathFields = Set.copyOf(fieldPathFieldNames);
    labelSourceIsUrn = labelSourceIsUrn(this.entitySpecs);
  }

  /**
   * A shared-label hasValues field stores only true. False is the field being missing. A direct
   * has-field stores true and false, so it is not listed here.
   */
  public boolean falseIsMissing(@Nonnull String fieldName) {
    return sharedHasValues.contains(parent(fieldName));
  }

  /** True when V3 normalizes this field as schema field paths (typed {@code SchemaFieldPath}). */
  public boolean isFieldPathField(@Nonnull String fieldName) {
    return fieldPathFields.contains(parent(fieldName));
  }

  /**
   * The label is indexed by {@code copy_to} and is absent from {@code _source}. Every contributor
   * keeps a different source name, so the projector omits that root and the value lives in doc
   * values. The label's type does not matter: a count, a timestamp, a keyword, or a URN.
   */
  public boolean storedViaCopyTo(@Nonnull String fieldName) {
    Field field = fields.get(parent(fieldName));
    if (field == null || field.getSourceFields().isEmpty()) {
      return false;
    }
    String indexed = parent(fieldName);
    return field.getSourceFields().stream().noneMatch(indexed::equals);
  }

  /**
   * A parsed URN label clears the root string. Its keywords are copied from the aspect and are not
   * in {@code _source}, even when a contributor uses the label as its own field name.
   */
  public boolean parsedKeywordLabel(@Nonnull String fieldName) {
    Field field = fields.get(parent(fieldName));
    return field != null && field.isParsedKeywordLabel();
  }

  /**
   * The field opted into {@code v3.lowercase}. Case-insensitive contains, prefix, and suffix read
   * {@code <field>.lowercase}. Absent means the keyword is case-sensitive.
   */
  public boolean hasLowercaseSubfield(@Nonnull String fieldName) {
    Field field = fields.get(parent(fieldName));
    return field != null && field.isLowercase();
  }

  /**
   * The boolean a label writes when a source is populated. Degree 0 is {@code hasDescription} for
   * {@code description}. Degree 1 is {@code hasDescription_1} for {@code description_1}. Empty when
   * the field declares none or the source spans multiple degree-specific labels.
   */
  @Nonnull
  public Optional<String> hasValuesFieldName(@Nonnull String fieldName) {
    Field field = fields.get(parent(fieldName));
    if (field == null || field.getHasValuesFieldNames().size() != 1) {
      return Optional.empty();
    }
    return Optional.of(field.getHasValuesFieldNames().get(0));
  }

  /**
   * The booleans written when a source is populated. A source shared across entity types can point
   * at more than one degree-specific label and therefore more than one boolean.
   */
  @Nonnull
  public List<String> hasValuesFieldNames(@Nonnull String fieldName) {
    Field field = fields.get(parent(fieldName));
    return field == null ? List.of() : field.getHasValuesFieldNames();
  }

  public boolean contains(@Nonnull String fieldName) {
    return fields.containsKey(parent(fieldName));
  }

  public boolean supports(@Nonnull String fieldName, @Nonnull Intent intent) {
    Field field = selectField(parent(fieldName), intent);
    return field != null && field.supports(intent);
  }

  @Nonnull
  public Field resolve(@Nonnull String fieldName, @Nonnull Intent intent) {
    String parent = parent(fieldName);
    Field field =
        Optional.ofNullable(selectField(parent, intent))
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        "Search V3 field '"
                            + fieldName
                            + "' is not declared in the entity registry"));
    if (!field.supports(intent)) {
      throw new IllegalArgumentException(
          "Search V3 field '"
              + fieldName
              + "' does not support "
              + intent.name().toLowerCase()
              + " queries");
    }
    return field;
  }

  /**
   * Exact, filter, facet, and sort of a URN source read {@code <label>_urn}. The same lookup of a
   * source that is not a URN reads the label value. The label name itself uses the URN sibling only
   * when every source of that label is a URN.
   */
  @Nullable
  private String urnSourcePath(
      @Nonnull String fieldName, @Nonnull Field field, @Nonnull Intent intent) {
    if (intent != Intent.EXACT
        && intent != Intent.FILTER
        && intent != Intent.FACET
        && intent != Intent.SORT) {
      return null;
    }
    Map<String, Boolean> sources = labelSourceIsUrn.get(field.getPath());
    if (sources == null) {
      return null;
    }
    Boolean urn = sources.get(parent(fieldName));
    if (urn == null) {
      return null;
    }
    if (!urn) {
      return field.getPath();
    }
    if (V3SearchFields.isParsedKeywordLabel(field.getPath(), entitySpecs)
        || V3SearchFields.labelKeepsFullUrn(field.getPath(), entitySpecs)) {
      return V3SearchFields.fullUrnField(field.getPath());
    }
    return null;
  }

  /**
   * Whether each source of a label is a URN. A key equal to the label is every source of that
   * label.
   */
  @Nonnull
  private static Map<String, Map<String, Boolean>> labelSourceIsUrn(
      @Nonnull Collection<EntitySpec> entitySpecs) {
    Map<String, Map<String, Boolean>> byLabel = new LinkedHashMap<>();
    Map<String, Boolean> allUrn = new LinkedHashMap<>();
    for (EntitySpec entity : entitySpecs) {
      for (SearchableFieldSpec spec : fieldSpecs(entity)) {
        SearchableAnnotation annotation = spec.getSearchableAnnotation().resolvedForV3();
        if (annotation == null || !annotation.isV3Searchable()) {
          continue;
        }
        String label = annotation.indexedFieldName().orElse(annotation.getFieldName());
        boolean urn = V3SearchFields.contributesParsedUrn(spec);
        Map<String, Boolean> sources = byLabel.computeIfAbsent(label, key -> new LinkedHashMap<>());
        allUrn.merge(label, urn, Boolean::logicalAnd);
        recordLabelSource(sources, label, annotation.getFieldName(), urn);
        Optional.ofNullable(annotation.getFieldNameAliases())
            .orElse(List.of())
            .forEach(alias -> recordLabelSource(sources, label, alias, urn));
      }
    }
    allUrn.forEach((label, urn) -> byLabel.get(label).put(label, urn));
    Map<String, Map<String, Boolean>> frozen = new LinkedHashMap<>();
    byLabel.forEach((label, sources) -> frozen.put(label, Map.copyOf(sources)));
    return Map.copyOf(frozen);
  }

  private static void recordLabelSource(
      @Nonnull Map<String, Boolean> sources,
      @Nonnull String label,
      @Nullable String name,
      boolean urn) {
    if (name == null || name.isEmpty() || label.equals(name)) {
      return;
    }
    sources.merge(name, urn, Boolean::logicalAnd);
  }

  @Nonnull
  private static List<SearchableFieldSpec> fieldSpecs(@Nonnull EntitySpec entity) {
    List<AspectSpec> aspects = entity.getAspectSpecs();
    if (aspects == null || aspects.isEmpty()) {
      List<SearchableFieldSpec> fields = entity.getSearchableFieldSpecs();
      return fields == null ? List.of() : fields;
    }
    List<SearchableFieldSpec> specs = new ArrayList<>();
    for (AspectSpec aspect : aspects) {
      if (aspect.getSearchableFieldSpecs() != null) {
        specs.addAll(aspect.getSearchableFieldSpecs());
      }
    }
    return specs;
  }

  @Nullable
  private Field selectField(@Nonnull String fieldName, @Nonnull Intent intent) {
    // Exact-match scoring may still target a retained source root directly. Criteria, facets, and
    // sorts select the shared label that represents the concept across entity types.
    if (intent == Intent.EXACT && exactSourceFields.containsKey(fieldName)) {
      return exactSourceFields.get(fieldName);
    }
    return fields.get(fieldName);
  }

  @Nonnull
  public String exactPath(@Nonnull String fieldName, @Nonnull Intent intent) {
    Field field = resolve(fieldName, intent);
    String urnValue = urnSourcePath(fieldName, field, intent);
    if (urnValue != null) {
      return urnValue;
    }
    // The logical field stores the parsed name. The complete URN is the <field>_urn sibling.
    if (field.isParsedKeywordLabel()) {
      if (intent == Intent.EXACT || intent == Intent.FULL_TEXT) {
        return field.getPath();
      }
      return V3SearchFields.fullUrnField(field.getPath());
    }
    if (field.isFullUrnOnly()) {
      return V3SearchFields.fullUrnField(field.getPath());
    }
    return field.getPath();
  }

  /**
   * Analyzed subfields of a text-only label. A contains filter matches these fields. An indexed
   * label contains on its keyword path instead.
   */
  @Nonnull
  public List<String> analyzedPaths(@Nonnull String fieldName) {
    Field field = resolve(fieldName, Intent.CONTAIN);
    if (field.isIndexed()) {
      throw new IllegalArgumentException(
          "Search V3 field '" + fieldName + "' contains on its keyword field");
    }
    if (!field.getAnalyzedPaths().isEmpty()) {
      return field.getAnalyzedPaths();
    }
    List<String> paths = new ArrayList<>();
    if (field.getSubfields().contains(V3SearchFields.TEXT)) {
      paths.add(field.getPath() + V3SearchFields.TEXT_SUFFIX);
    }
    if (field.getSubfields().contains(V3SearchFields.STEMMED)) {
      paths.add(field.getPath() + V3SearchFields.STEMMED_SUFFIX);
    }
    return List.copyOf(paths);
  }

  /**
   * Case-folded complete URN. Follows {@code exactPath}: a URN source reads {@code
   * <label>_urn.lowercase}, and a source that reads the label value does not. A parsed root reads
   * the same sibling. The document URN reads {@code urn.lowercase}, and its parsed identity reads
   * {@code urn_name.lowercase}. Empty when the field has no case-folded URN.
   */
  @Nonnull
  public String lowercaseFullUrnPath(@Nonnull String fieldName) {
    Field field = fields.get(parent(fieldName));
    if (field == null) {
      return "";
    }
    // A mixed label shares one field. The full-URN flag would send every source to <label>_urn,
    // including a value that exactPath keeps on the label.
    String urnPath = urnSourcePath(fieldName, field, Intent.FILTER);
    if (urnPath != null) {
      return V3SearchFields.fullUrnField(field.getPath()).equals(urnPath)
          ? V3SearchFields.fullUrnLowercaseField(field.getPath())
          : "";
    }
    if (field.isParsedKeywordLabel() || field.isFullUrnOnly()) {
      return V3SearchFields.fullUrnLowercaseField(field.getPath());
    }
    if (MappingConstants.URN_FIELD.equals(field.getPath())
        || MappingConstants.URN_NAME_FIELD.equals(field.getPath())) {
      return field.getPath() + "." + V3SearchFields.LOWERCASE;
    }
    return "";
  }

  /**
   * Parsed keywords exact match reads for this field. A URN root points at the logical field,
   * including a field such as {@code owners} that has no analyzers. {@code other} points at each
   * contributing aspect keyword.
   */
  @Nonnull
  public List<String> parsedKeywordPaths(@Nonnull String fieldName) {
    Field field = fields.get(parent(fieldName));
    if (field == null) {
      return List.of();
    }
    return field.getParsedExactPaths();
  }

  /**
   * Exact keywords for a full-text URN. A URN label points at the parsed root. {@code other} points
   * at each contributing aspect keyword.
   */
  @Nonnull
  private static Map<String, List<String>> parsedKeywordPaths(
      @Nonnull Collection<EntitySpec> entitySpecs) {
    Map<String, List<String>> paths = new LinkedHashMap<>();
    for (EntitySpec entity : entitySpecs) {
      if (entity.getAspectSpecs() == null) {
        continue;
      }
      for (AspectSpec aspect : entity.getAspectSpecs()) {
        for (SearchableFieldSpec spec : aspect.getSearchableFieldSpecs()) {
          if (!V3SearchFields.contributesParsedUrn(spec)) {
            continue;
          }
          String fieldName = spec.getSearchableAnnotation().resolvedForV3().getFieldName();
          String aspectParsed =
              MappingConstants.ASPECTS_FIELD_NAME
                  + "."
                  + aspect.getName()
                  + "."
                  + V3SearchFields.parsedUrnField(fieldName);
          List<String> destinations = V3SearchFields.parsedNameDestinations(spec, entitySpecs);
          if (destinations.isEmpty()) {
            if (!V3SearchFields.contributesFullTextUrn(spec)) {
              continue;
            }
            destinations = List.of(fieldName);
          }
          for (String destination : destinations) {
            boolean parsedRoot = V3SearchFields.isParsedUrnRoot(destination, entitySpecs);
            String exact = parsedRoot ? destination : aspectParsed;
            List<String> exactPaths =
                paths.computeIfAbsent(destination, ignored -> new ArrayList<>());
            if (!exactPaths.contains(exact)) {
              exactPaths.add(exact);
            }
          }
        }
      }
    }
    return paths;
  }

  @Nonnull
  public Set<String> sourceFields(@Nonnull String fieldName) {
    return resolve(fieldName, Intent.FILTER).getSourceFields();
  }

  /**
   * A V2 field name follows its shared label when every labeled contributor agrees. The shared
   * mapping copies an unlabeled root of the same name into that label, so the label represents the
   * concept across entity types. The same name at two degrees stays the source field, so a filter
   * on it does not pick one degree for every entity.
   */
  private static void aliasSource(
      Map<String, MutableField> byName,
      Map<String, MutableField> sources,
      Map<String, MutableField> aliasedTo,
      Set<String> splitSourceNames,
      Set<String> labels,
      String name,
      MutableField indexedField) {
    if (splitSourceNames.contains(name)) {
      MutableField source = sources.get(name);
      if (source != null) {
        source.addSearchTarget(indexedField);
      }
      return;
    }
    // The map key of a label is that label. A source renamed onto a different label must not
    // replace it, or a quoted name query follows that source (id.text) instead of name.text.
    // A source of the same name at another degree must not copy that degree's presence field onto
    // the label either: hasDescription would no longer answer whether the entity itself has one.
    MutableField occupant = byName.get(name);
    if (labels.contains(name)
        && occupant != null
        && occupant != indexedField
        && name.equals(occupant.path)) {
      return;
    }
    MutableField prior = aliasedTo.get(name);
    if (prior != null && prior != indexedField) {
      splitSourceNames.add(name);
      MutableField source = sources.get(name);
      if (source != null) {
        source.addSearchTarget(prior);
        source.addSearchTarget(indexedField);
        byName.put(name, source);
      } else {
        byName.remove(name);
      }
      return;
    }
    aliasedTo.put(name, indexedField);
    byName.put(name, indexedField);
  }

  /** A date copied into a root {@code _system} object. Sort, range, and filter all read it. */
  private static void registerSystemTime(Map<String, MutableField> byName, String field) {
    if (byName.containsKey(field)) {
      return;
    }
    MutableField time = new MutableField(field);
    time.addRoot(FieldMapping.root(Type.DATETIME), "system time " + field);
    byName.put(field, time);
  }

  private static String parent(String fieldName) {
    String current = fieldName;
    boolean stripped = true;
    while (stripped) {
      stripped = false;
      for (String suffix :
          List.of(
              ESUtils.KEYWORD_SUFFIX,
              V3SearchFields.TEXT_SUFFIX,
              V3SearchFields.STEMMED_SUFFIX,
              "." + V3SearchFields.PARSED_KEYWORD,
              "." + V3SearchFields.LOWERCASE,
              ".ngram",
              ".delimited",
              ".wordGrams2")) {
        if (current.endsWith(suffix) && current.length() > suffix.length()) {
          current = current.substring(0, current.length() - suffix.length());
          stripped = true;
          break;
        }
      }
    }
    return current;
  }

  @Value
  public static class Field {
    @Nonnull String path;
    @Nonnull List<String> parsedExactPaths;
    @Nonnull Type rootType;
    boolean indexed;
    boolean docValues;
    boolean parsedKeywordLabel;
    boolean fullUrnOnly;
    @Nonnull Set<String> subfields;
    @Nonnull Set<String> sourceFields;
    @Nonnull Set<Intent> supportedIntents;
    @Nonnull List<String> hasValuesFieldNames;
    @Nonnull List<String> analyzedPaths;
    boolean lowercase;

    boolean supports(Intent intent) {
      return supportedIntents.contains(intent);
    }
  }

  private static void indexSearchableField(
      EntitySpec entity,
      @Nullable AspectSpec aspect,
      SearchableFieldSpec spec,
      Map<String, MutableField> byName,
      Map<String, MutableField> sources,
      Map<String, List<SearchableFieldSpec>> byLabel,
      Map<String, List<String>> labelContributors,
      Map<String, List<SearchableFieldSpec>> leafLabels,
      Map<String, List<String>> leafLabelContributors,
      Set<String> sharedHasValuesNames,
      Set<String> fieldPathFieldNames,
      Map<String, String> directHasValues) {
    if (!spec.getSearchableAnnotation().isV3Searchable()) {
      return;
    }
    SearchableAnnotation annotation = spec.getSearchableAnnotation().resolvedForV3();
    FieldMapping root = FieldMapping.rootOf(FieldMapping.of(annotation));
    String described = contributor(entity, aspect, spec, annotation, root);
    if (annotation.isV3FieldPath()) {
      fieldPathFieldNames.add(annotation.getFieldName());
      Optional.ofNullable(annotation.getFieldNameAliases())
          .orElse(List.of())
          .forEach(fieldPathFieldNames::add);
      annotation.indexedFieldName().ifPresent(fieldPathFieldNames::add);
    }
    V3SearchFields.fieldPathLeafDestination(annotation)
        .ifPresent(
            leafLabel -> {
              leafLabels.computeIfAbsent(leafLabel, ignored -> new ArrayList<>()).add(spec);
              leafLabelContributors
                  .computeIfAbsent(leafLabel, ignored -> new ArrayList<>())
                  .add(described);
            });
    MutableField source =
        byName.computeIfAbsent(
            annotation.getFieldName(), ignored -> new MutableField(annotation.getFieldName()));
    source.addRoot(root, described);
    source.addSource(annotation.getFieldName());
    sources.put(annotation.getFieldName(), source);
    Optional.ofNullable(annotation.getFieldNameAliases())
        .orElse(List.of())
        .forEach(
            alias ->
                byName
                    .computeIfAbsent(alias, ignored -> new MutableField(annotation.getFieldName()))
                    .merge(source));
    if (annotation.indexedFieldName().isPresent()) {
      annotation.getHasValuesFieldName().ifPresent(source::setHasValues);
      annotation
          .indexedHasValuesFieldName()
          .ifPresent(
              field ->
                  byName
                      .computeIfAbsent(field, ignored -> new MutableField(field))
                      .addRoot(FieldMapping.root(Type.BOOLEAN), described + " hasValues=" + field));
      SearchableAnnotation.sharedHasValuesName(annotation)
          .ifPresent(
              field ->
                  byName
                      .computeIfAbsent(field, ignored -> new MutableField(field))
                      .addRoot(FieldMapping.root(Type.BOOLEAN), described + " hasValues=" + field));
    } else {
      SearchableAnnotation.sharedHasValuesName(annotation)
          .ifPresent(
              name -> {
                throw new IllegalArgumentException(
                    "Search V3 field '"
                        + annotation.getFieldName()
                        + "' sets v3.hasValuesFieldName '"
                        + name
                        + "' without a searchLabel. That name is a copy_to target and needs one.");
              });
      V3SearchFields.directHasValuesName(spec.getSearchableAnnotation())
          .ifPresent(
              name -> {
                recordDirectHasValues(directHasValues, name, annotation.getFieldName());
                byName
                    .computeIfAbsent(name, ignored -> new MutableField(name))
                    .addRoot(FieldMapping.root(Type.BOOLEAN), described + " hasValues=" + name);
              });
    }
    annotation
        .getNumValuesFieldName()
        .ifPresent(
            field ->
                byName
                    .computeIfAbsent(field, ignored -> new MutableField(field))
                    .addRoot(FieldMapping.root(Type.COUNT), described + " numValues=" + field));
    annotation
        .indexedFieldName()
        .ifPresent(
            indexedName -> {
              byLabel.computeIfAbsent(indexedName, ignored -> new ArrayList<>()).add(spec);
              labelContributors
                  .computeIfAbsent(indexedName, ignored -> new ArrayList<>())
                  .add(described);
              annotation.indexedHasValuesFieldName().ifPresent(sharedHasValuesNames::add);
              SearchableAnnotation.sharedHasValuesName(annotation)
                  .ifPresent(sharedHasValuesNames::add);
            });
    if (annotation.isV3Lowercase()
        || annotation.getFieldType() == SearchableAnnotation.FieldType.KEYWORD) {
      String indexed = annotation.indexedFieldName().orElse(annotation.getFieldName());
      MutableField indexedField =
          indexed.equals(annotation.getFieldName())
              ? source
              : byName.computeIfAbsent(indexed, ignored -> new MutableField(indexed));
      indexedField.setLowercase(annotation.isV3Lowercase(), described);
    }
  }

  /** A direct boolean has one writer. A second source would overwrite the first one's value. */
  private static void recordDirectHasValues(
      @Nonnull Map<String, String> direct, @Nonnull String hasName, @Nonnull String sourceField) {
    String previous = direct.putIfAbsent(hasName, sourceField);
    if (previous != null && !previous.equals(sourceField)) {
      throw new IllegalArgumentException(
          "Search V3 has-field '"
              + hasName
              + "' is declared by both '"
              + previous
              + "' and '"
              + sourceField
              + "'");
    }
  }

  /** The boolean attached to a label: the shared V3 name when set, otherwise the top-level name. */
  @Nonnull
  private static Optional<String> labelHasValues(@Nonnull SearchableAnnotation annotation) {
    Optional<String> shared = SearchableAnnotation.sharedHasValuesName(annotation);
    if (shared.isPresent()) {
      return shared;
    }
    Optional<String> declared = annotation.indexedHasValuesFieldName();
    return declared == null ? Optional.empty() : declared;
  }

  private static String contributor(
      EntitySpec entity,
      @Nullable AspectSpec aspect,
      SearchableFieldSpec spec,
      SearchableAnnotation annotation,
      FieldMapping root) {
    String owner =
        aspect == null
            ? String.valueOf(entity.getName())
            : entity.getName() + "." + aspect.getName();
    return owner
        + " "
        + spec.getPath()
        + " fieldName="
        + annotation.getFieldName()
        + " fieldType="
        + annotation.getFieldType()
        + " "
        + root.getType()
        + " index="
        + root.isIndex()
        + " docValues="
        + root.isDocValues();
  }

  private static final class MutableField {
    private final String path;
    private FieldMapping root;
    private String rootContributor;
    private boolean parsedKeywordLabel;
    private boolean fullUrnOnly;
    private final List<String> parsedExactPaths = new ArrayList<>();
    private final Set<String> subfields = new LinkedHashSet<>();
    private final Set<String> sources = new LinkedHashSet<>();
    private final Set<String> hasValuesFieldNames = new LinkedHashSet<>();
    private final Set<String> analyzedPaths = new LinkedHashSet<>();
    private Boolean lowercase;

    private MutableField(String path) {
      this.path = path;
    }

    private void addRoot(FieldMapping candidate, @Nullable String contributor) {
      if (root != null && !root.sameRoot(candidate)) {
        throw new IllegalArgumentException(
            "Search V3 field '"
                + path
                + "' resolves to incompatible exact roots: "
                + rootContributor
                + " vs "
                + contributor);
      }
      root = candidate;
      if (contributor != null) {
        rootContributor = contributor;
      }
    }

    private void addSubfield(FieldMapping subfield) {
      subfields.add(subfield.getSubfield());
    }

    private void addSource(String source) {
      sources.add(source);
    }

    private void setHasValues(String name) {
      if (!hasValuesFieldNames.isEmpty() && !hasValuesFieldNames.contains(name)) {
        throw new IllegalArgumentException(
            "Search V3 field '"
                + path
                + "' declares both '"
                + hasValuesFieldNames.iterator().next()
                + "' and '"
                + name
                + "' as hasValuesFieldName");
      }
      hasValuesFieldNames.add(name);
    }

    private void addSearchTarget(MutableField target) {
      hasValuesFieldNames.addAll(target.hasValuesFieldNames);
      if (target.subfields.contains(V3SearchFields.TEXT)) {
        analyzedPaths.add(target.path + "." + V3SearchFields.TEXT);
      }
      if (target.subfields.contains(V3SearchFields.STEMMED)) {
        analyzedPaths.add(target.path + "." + V3SearchFields.STEMMED);
      }
    }

    private void setLowercase(boolean value, @Nullable String contributor) {
      if (lowercase != null && lowercase != value) {
        throw new IllegalArgumentException(
            "Search V3 field '"
                + path
                + "' contributors disagree on v3.lowercase"
                + (contributor == null ? "" : ": " + contributor));
      }
      lowercase = value;
    }

    private void merge(MutableField source) {
      if (source.root != null) {
        addRoot(source.root, source.rootContributor);
      }
      subfields.addAll(source.subfields);
      sources.addAll(source.sources);
      hasValuesFieldNames.addAll(source.hasValuesFieldNames);
      analyzedPaths.addAll(source.analyzedPaths);
    }

    private Field toField() {
      FieldMapping resolvedRoot =
          Optional.ofNullable(root).orElseGet(() -> FieldMapping.root(Type.KEYWORD));
      EnumSet<Intent> intents = EnumSet.noneOf(Intent.class);
      boolean analyzed =
          subfields.contains(V3SearchFields.TEXT) || subfields.contains(V3SearchFields.STEMMED);
      if (resolvedRoot.isIndex()) {
        intents.add(Intent.FILTER);
        intents.add(Intent.EXACT);
        intents.add(Intent.RANGE);
        // A wildcard on a boolean is rejected by the engine and fails the whole search.
        if (resolvedRoot.getType() != Type.BOOLEAN) {
          intents.add(Intent.CONTAIN);
        }
      } else if (analyzed) {
        intents.add(Intent.CONTAIN);
      }
      if (!analyzedPaths.isEmpty()) {
        intents.add(Intent.CONTAIN);
      }
      if (resolvedRoot.isDocValues()) {
        intents.add(Intent.FACET);
        intents.add(Intent.SORT);
      }
      if (analyzed) {
        intents.add(Intent.FULL_TEXT);
      }
      return new Field(
          path,
          List.copyOf(parsedExactPaths),
          resolvedRoot.getType(),
          resolvedRoot.isIndex(),
          resolvedRoot.isDocValues(),
          parsedKeywordLabel,
          fullUrnOnly,
          Set.copyOf(subfields),
          Set.copyOf(sources),
          Set.copyOf(intents),
          List.copyOf(hasValuesFieldNames),
          List.copyOf(analyzedPaths),
          Boolean.TRUE.equals(lowercase));
    }
  }
}
