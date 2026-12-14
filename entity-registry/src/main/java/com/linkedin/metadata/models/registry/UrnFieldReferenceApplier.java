package com.linkedin.metadata.models.registry;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.ConfigEntitySpec;
import com.linkedin.metadata.models.DefaultEntitySpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.ModelValidationException;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.RelationshipEdgeUniquenessValidator;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.SearchableRefFieldSpec;
import com.linkedin.metadata.models.UrnValidationFieldSpec;
import com.linkedin.metadata.models.annotation.RelationshipAnnotation;
import com.linkedin.metadata.models.annotation.UrnValidationAnnotation;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;

/**
 * Applies {@code referenceableFrom} declarations: adds the declaring entity type to the
 * {@code @Relationship} and {@code @UrnValidation} annotations of a URN field, on every entity that
 * carries the aspect. Whether a field can take the type is read from the model: its schema type
 * must accept any URN. Does not mutate the maps it is given, so a failure leaves the caller free to
 * keep the previous registry.
 */
final class UrnFieldReferenceApplier {

  private static final String URN_TYPEREF = "com.linkedin.common.Urn";
  private static final String URN_CLASS = "com.linkedin.common.urn.Urn";
  private static final String TYPED_URN_VALIDATOR =
      "com.linkedin.common.validator.TypedUrnValidator";

  @Value
  static class Result {
    static final Result EMPTY = new Result(Map.of(), Map.of(), List.of());

    @Nonnull Map<String, EntitySpec> entities;
    @Nonnull Map<String, AspectSpec> aspects;

    /** The new declarations as applied, each naming its entity as the entity spec spells it. */
    @Nonnull List<DeclaredUrnFieldReference> references;
  }

  private UrnFieldReferenceApplier() {}

  /**
   * @param newReferences declarations of the registry being merged; their declaring entity must be
   *     one that registry defines
   * @param priorReferences declarations already applied by earlier registries. They are applied
   *     again so an entity or aspect spec a later registry brings in keeps the added types.
   * @param registeredAspects the registry's aspect map, kept in step with the entity specs
   * @param registryName the registry being merged, named in errors that an earlier declaration
   *     raises against it
   */
  @Nonnull
  static Result apply(
      @Nonnull final String registryName,
      @Nonnull final List<DeclaredUrnFieldReference> newReferences,
      @Nonnull final Collection<DeclaredUrnFieldReference> priorReferences,
      @Nonnull final Map<String, EntitySpec> baseEntities,
      @Nonnull final Map<String, EntitySpec> pendingEntities,
      @Nonnull final Map<String, AspectSpec> registeredAspects,
      @Nonnull final Set<String> coreEntityNames)
      throws EntityRegistryException {
    if (newReferences.isEmpty() && priorReferences.isEmpty()) {
      return Result.EMPTY;
    }
    List<DeclaredUrnFieldReference> declared = new ArrayList<>(newReferences.size());
    for (DeclaredUrnFieldReference reference : newReferences) {
      declared.add(checkDeclaringEntity(reference, pendingEntities, coreEntityNames));
    }

    Map<String, EntitySpec> rewrittenEntities = new HashMap<>();
    Map<String, AspectSpec> rewrittenAspects = new HashMap<>();
    Set<String> allEntityKeys = new LinkedHashSet<>(baseEntities.keySet());
    allEntityKeys.addAll(pendingEntities.keySet());

    List<DeclaredUrnFieldReference> references = new ArrayList<>(priorReferences);
    references.addAll(declared);
    for (int i = 0; i < references.size(); i++) {
      DeclaredUrnFieldReference reference = references.get(i);
      try {
        applyOne(
            reference,
            allEntityKeys,
            baseEntities,
            pendingEntities,
            registeredAspects,
            rewrittenEntities,
            rewrittenAspects);
      } catch (UrnFieldReferenceException e) {
        if (i >= priorReferences.size()) {
          throw e;
        }
        // An earlier plugin's declaration failed against what this registry brings in, such as its
        // own copy of the aspect. Name this registry: it is the one that changed.
        throw new UrnFieldReferenceException(
            "Registry '"
                + registryName
                + "' conflicts with a referenceableFrom declared by an earlier plugin: "
                + e.getMessage());
      }
    }
    return new Result(rewrittenEntities, rewrittenAspects, List.copyOf(declared));
  }

  private static void applyOne(
      @Nonnull final DeclaredUrnFieldReference reference,
      @Nonnull final Set<String> allEntityKeys,
      @Nonnull final Map<String, EntitySpec> baseEntities,
      @Nonnull final Map<String, EntitySpec> pendingEntities,
      @Nonnull final Map<String, AspectSpec> registeredAspects,
      @Nonnull final Map<String, EntitySpec> rewrittenEntities,
      @Nonnull final Map<String, AspectSpec> rewrittenAspects)
      throws UrnFieldReferenceException {
    // Every entity usually shares one spec instance per aspect; widen each instance once.
    Map<AspectSpec, AspectSpec> widened = new IdentityHashMap<>();
    boolean carried = false;
    for (String key : allEntityKeys) {
      EntitySpec entity = currentSpec(key, rewrittenEntities, pendingEntities, baseEntities);
      AspectSpec aspectSpec = entity == null ? null : entity.getAspectSpec(reference.getAspect());
      if (aspectSpec == null) {
        continue;
      }
      carried = true;
      AspectSpec updated = widenOnce(widened, aspectSpec, reference);
      if (updated != aspectSpec) {
        EntitySpec rewritten = replaceAspect(entity, updated);
        try {
          RelationshipEdgeUniquenessValidator.validate(rewritten);
        } catch (ModelValidationException e) {
          // Raised as a referenceableFrom error: the declaration caused the conflict, so it
          // follows the plugin soft-ignore flag like any other invalid declaration.
          throw new UrnFieldReferenceException(
              "referenceableFrom of '"
                  + reference.getEntityName()
                  + "' on "
                  + reference.getAspect()
                  + " "
                  + reference.getPath()
                  + " creates a duplicate relationship edge: "
                  + e.getMessage());
        }
        rewrittenEntities.put(key, rewritten);
      }
    }
    if (!carried) {
      throw new UrnFieldReferenceException(
          "referenceableFrom of '"
              + reference.getEntityName()
              + "' names aspect '"
              + reference.getAspect()
              + "', which no entity in the registry has");
    }

    AspectSpec registered = rewrittenAspects.get(reference.getAspect());
    if (registered == null) {
      registered = registeredAspects.get(reference.getAspect());
    }
    if (registered != null) {
      AspectSpec updated = widenOnce(widened, registered, reference);
      if (updated != registered) {
        rewrittenAspects.put(reference.getAspect(), updated);
      }
    }
  }

  /**
   * Checks the declaring entity is one the registry being merged defines, and returns the
   * declaration naming it as its entity spec does. The lookup ignores case, but writes compare the
   * type in a URN exactly, and a later plugin version keeps the name the first one gave the entity.
   */
  @Nonnull
  private static DeclaredUrnFieldReference checkDeclaringEntity(
      @Nonnull final DeclaredUrnFieldReference reference,
      @Nonnull final Map<String, EntitySpec> pendingEntities,
      @Nonnull final Set<String> coreEntityNames)
      throws UrnFieldReferenceException {
    String key = reference.getEntityName().toLowerCase(Locale.ROOT);
    if (coreEntityNames.contains(key)) {
      throw new UrnFieldReferenceException(
          "referenceableFrom can only be declared on entity types a plugin defines. '"
              + reference.getEntityName()
              + "' is a core entity type");
    }
    EntitySpec declaring = pendingEntities.get(key);
    if (declaring == null) {
      throw new UrnFieldReferenceException(
          "referenceableFrom is declared on '"
              + reference.getEntityName()
              + "', which is not an entity defined by the plugin registry");
    }
    if (declaring.getName().equals(reference.getEntityName())) {
      return reference;
    }
    return new DeclaredUrnFieldReference(
        declaring.getName(), reference.getAspect(), reference.getPath());
  }

  @Nonnull
  private static AspectSpec widenOnce(
      @Nonnull final Map<AspectSpec, AspectSpec> widened,
      @Nonnull final AspectSpec aspectSpec,
      @Nonnull final DeclaredUrnFieldReference reference)
      throws UrnFieldReferenceException {
    AspectSpec updated = widened.get(aspectSpec);
    if (updated == null) {
      updated = widen(aspectSpec, reference);
      widened.put(aspectSpec, updated);
    }
    return updated;
  }

  /** Checks the field can take the declaring type and returns the aspect with it added. */
  @Nonnull
  private static AspectSpec widen(
      @Nonnull final AspectSpec aspectSpec, @Nonnull final DeclaredUrnFieldReference reference)
      throws UrnFieldReferenceException {
    String path = reference.getPath();
    String field = aspectSpec.getName() + " " + path;

    DataSchema leaf = fieldSchema(aspectSpec.getPegasusSchema(), path);
    if (leaf == null) {
      throw new UrnFieldReferenceException(
          "referenceableFrom of '"
              + reference.getEntityName()
              + "': aspect "
              + aspectSpec.getName()
              + " has no field at "
              + path
              + ". Fields that can be referenced: "
              + referenceablePaths(aspectSpec));
    }
    String typeProblem = urnTypeProblem(leaf);
    if (typeProblem != null) {
      throw new UrnFieldReferenceException(
          "referenceableFrom of '"
              + reference.getEntityName()
              + "': "
              + field
              + " "
              + typeProblem
              + ". Only fields typed com.linkedin.common.Urn can reference a plugin entity; the core"
              + " model must change before this field can");
    }
    for (SearchableRefFieldSpec searchableRef : aspectSpec.getSearchableRefFieldSpecs()) {
      if (searchableRef.getPath().toString().equals(path)) {
        throw new UrnFieldReferenceException(
            "referenceableFrom of '"
                + reference.getEntityName()
                + "': "
                + field
                + " has @SearchableRef, which indexes a single entity type ("
                + searchableRef.getSearchableRefAnnotation().getRefType()
                + ")");
      }
    }

    RelationshipFieldSpec relationship = aspectSpec.getRelationshipFieldSpecMap().get(path);
    UrnValidationFieldSpec urnValidation = aspectSpec.getUrnValidationFieldSpecMap().get(path);
    if (relationship == null && urnValidation == null) {
      throw new UrnFieldReferenceException(
          "referenceableFrom of '"
              + reference.getEntityName()
              + "': "
              + field
              + " has no @Relationship or @UrnValidation, so it already accepts any entity type and"
              + " has no relationship to extend. Fields that can be referenced: "
              + referenceablePaths(aspectSpec));
    }

    String entityType = reference.getEntityName();
    RelationshipFieldSpec newRelationship = null;
    if (relationship != null) {
      RelationshipAnnotation annotation =
          relationship.getRelationshipAnnotation().withAdditionalDestinationType(entityType);
      if (annotation != relationship.getRelationshipAnnotation()) {
        newRelationship =
            new RelationshipFieldSpec(
                relationship.getPath(), annotation, relationship.getPegasusSchema());
      }
    }
    UrnValidationFieldSpec newUrnValidation = null;
    if (urnValidation != null) {
      UrnValidationAnnotation annotation =
          urnValidation.getUrnValidationAnnotation().withAdditionalEntityType(entityType);
      if (annotation != urnValidation.getUrnValidationAnnotation()) {
        newUrnValidation =
            new UrnValidationFieldSpec(
                urnValidation.getPath(), annotation, urnValidation.getPegasusSchema());
      }
    }
    if (newRelationship == null && newUrnValidation == null) {
      return aspectSpec;
    }
    return aspectSpec.withUrnFieldSpecs(newRelationship, newUrnValidation);
  }

  /**
   * The declared schema of the field at {@code path}, typerefs kept, or {@code null} when the path
   * does not exist. Field specs hold the dereferenced schema, which has lost the URN type.
   */
  @Nullable
  static DataSchema fieldSchema(
      @Nonnull final RecordDataSchema aspectSchema, @Nonnull final String path) {
    DataSchema current = aspectSchema;
    for (String segment : path.substring(1).split("/")) {
      DataSchema container = current.getDereferencedDataSchema();
      if ("*".equals(segment)) {
        if (container instanceof ArrayDataSchema) {
          current = ((ArrayDataSchema) container).getItems();
        } else if (container instanceof MapDataSchema) {
          current = ((MapDataSchema) container).getValues();
        } else {
          return null;
        }
      } else if (container instanceof RecordDataSchema) {
        RecordDataSchema.Field field = ((RecordDataSchema) container).getField(segment);
        if (field == null) {
          return null;
        }
        current = field.getType();
      } else if (container instanceof UnionDataSchema) {
        current = ((UnionDataSchema) container).getTypeByMemberKey(segment);
        if (current == null) {
          return null;
        }
      } else {
        return null;
      }
    }
    return current;
  }

  /**
   * Why a field of this schema cannot hold a URN of any entity type, or {@code null} when it can: a
   * {@code com.linkedin.common.Urn} typeref, a plain string, or a union with such a member.
   */
  @Nullable
  static String urnTypeProblem(@Nonnull final DataSchema schema) {
    DataSchema current = schema;
    while (current instanceof TyperefDataSchema) {
      TyperefDataSchema typeref = (TyperefDataSchema) current;
      if (URN_TYPEREF.equals(typeref.getFullName())) {
        return null;
      }
      String javaClass = nestedString(typeref.getProperties(), "java", "class");
      if (javaClass != null) {
        if (URN_CLASS.equals(javaClass)) {
          return null;
        }
        if (!isUrnClass(javaClass)) {
          return "is not a URN field (typeref " + typeref.getFullName() + ")";
        }
        String entityType =
            nestedString(typeref.getProperties(), "validate", TYPED_URN_VALIDATOR, "entityType");
        return "is typed "
            + typeref.getFullName()
            + (entityType == null ? "" : " (entityType: " + entityType + ")");
      }
      current = typeref.getRef();
    }
    if (current.getType() == DataSchema.Type.STRING) {
      return null;
    }
    if (current instanceof UnionDataSchema) {
      List<String> members = new ArrayList<>();
      for (UnionDataSchema.Member member : ((UnionDataSchema) current).getMembers()) {
        if (urnTypeProblem(member.getType()) == null) {
          return null;
        }
        members.add(member.getUnionMemberKey());
      }
      return "is a union of " + members + " with no com.linkedin.common.Urn member";
    }
    return "is not a URN field (type " + current.getType() + ")";
  }

  /**
   * Whether the typeref's custom class is a URN. A class this loader cannot see, such as one from a
   * plugin, counts as a URN so the field is refused rather than widened by mistake.
   */
  private static boolean isUrnClass(@Nonnull final String className) {
    try {
      return Urn.class.isAssignableFrom(
          Class.forName(className, false, UrnFieldReferenceApplier.class.getClassLoader()));
    } catch (ClassNotFoundException | LinkageError e) {
      return true;
    }
  }

  @Nullable
  private static String nestedString(
      @Nonnull final Map<String, Object> properties, String... keys) {
    Object value = properties;
    for (String key : keys) {
      if (!(value instanceof Map)) {
        return null;
      }
      value = ((Map<?, ?>) value).get(key);
    }
    return value instanceof String ? (String) value : null;
  }

  @Nonnull
  private static Set<String> referenceablePaths(@Nonnull final AspectSpec aspectSpec) {
    Set<String> paths = new TreeSet<>(aspectSpec.getRelationshipFieldSpecMap().keySet());
    paths.addAll(aspectSpec.getUrnValidationFieldSpecMap().keySet());
    paths.removeIf(
        candidate -> {
          DataSchema schema = fieldSchema(aspectSpec.getPegasusSchema(), candidate);
          return schema == null || urnTypeProblem(schema) != null;
        });
    return paths;
  }

  @Nullable
  private static EntitySpec currentSpec(
      @Nonnull final String key,
      @Nonnull final Map<String, EntitySpec> rewritten,
      @Nonnull final Map<String, EntitySpec> pending,
      @Nonnull final Map<String, EntitySpec> base) {
    EntitySpec spec = rewritten.get(key);
    if (spec != null) {
      return spec;
    }
    spec = pending.get(key);
    if (spec != null) {
      return spec;
    }
    return base.get(key);
  }

  @Nonnull
  private static EntitySpec replaceAspect(
      @Nonnull final EntitySpec existing, @Nonnull final AspectSpec replacement) {
    Map<String, AspectSpec> aspects = new LinkedHashMap<>();
    for (AspectSpec aspectSpec : existing.getAspectSpecs()) {
      aspects.put(
          aspectSpec.getName(),
          aspectSpec.getName().equals(replacement.getName()) ? replacement : aspectSpec);
    }
    if (existing instanceof ConfigEntitySpec) {
      return new ConfigEntitySpec(
          existing.getName(),
          existing.getKeyAspectName(),
          aspects.values(),
          existing.getSearchGroup(),
          existing.isViewUnrestricted());
    }
    if (existing instanceof DefaultEntitySpec) {
      return new DefaultEntitySpec(
          aspects.values(),
          existing.getEntityAnnotation(),
          existing.getSnapshotSchema(),
          existing.getAspectTyperefSchema());
    }
    return new PartialEntitySpec(aspects.values(), existing.getEntityAnnotation());
  }
}
