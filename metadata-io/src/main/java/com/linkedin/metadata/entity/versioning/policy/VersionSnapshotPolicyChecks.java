package com.linkedin.metadata.entity.versioning.policy;

import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_OF_RELATIONSHIP_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SNAPSHOT_GLOBAL_POLICY_ID;

import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.GlobalSnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/**
 * Checks one stored version snapshot policy against the entity registry. Used when the policy is
 * written (so every API rejects a bad one) and again when it is read (so a registry change that
 * invalidates a stored policy fails loudly instead of copying the wrong aspects).
 */
public final class VersionSnapshotPolicyChecks {

  private VersionSnapshotPolicyChecks() {}

  /**
   * Every problem with a policy; empty when it is valid.
   *
   * @param id the policy's key id: an entity type, or {@code global}
   * @param info the policy
   * @param registry the entity registry the policy must fit
   * @return the problems, one message each
   */
  @Nonnull
  public static List<String> check(
      @Nonnull String id,
      @Nonnull VersionSnapshotPolicyInfo info,
      @Nonnull EntityRegistry registry) {
    final List<String> errors = new ArrayList<>();
    final VersionSnapshotPolicyInfo.Policy policy = info.getPolicy();
    if (VERSION_SNAPSHOT_GLOBAL_POLICY_ID.equals(id)) {
      if (!policy.isGlobalSnapshotPolicy()) {
        errors.add("policy: the global policy must be a global policy, not an entity policy");
      } else {
        checkGlobal(policy.getGlobalSnapshotPolicy(), errors);
      }
      return errors;
    }
    if (!policy.isEntitySnapshotPolicy()) {
      errors.add(String.format("policy: the policy of %s must be an entity policy", id));
      return errors;
    }
    final Optional<EntitySpec> found = registry.findEntitySpec(id);
    if (found.isEmpty()) {
      errors.add("id: unknown entity type " + id);
      return errors;
    }
    // The registry matches names in any case, but policies are read by the exact type name.
    if (!found.get().getName().equals(id)) {
      errors.add(String.format("id: write the entity type as %s", found.get().getName()));
      return errors;
    }
    checkEntity(found.get(), policy.getEntitySnapshotPolicy(), registry, errors);
    return errors;
  }

  /** No global setting is defined yet, so any setting is a mistake rather than a silent no-op. */
  private static void checkGlobal(
      @Nonnull GlobalSnapshotPolicy global, @Nonnull List<String> errors) {
    for (String name : global.getSettings().keySet()) {
      errors.add("settings: unknown global setting " + name);
    }
  }

  private static void checkEntity(
      @Nonnull EntitySpec spec,
      @Nonnull EntitySnapshotPolicy policy,
      @Nonnull EntityRegistry registry,
      @Nonnull List<String> errors) {
    final String entityType = spec.getName();
    if (!spec.hasAspect(VERSION_PROPERTIES_ASPECT_NAME)) {
      errors.add(
          String.format(
              "id: %s has no versionProperties aspect, so it can't be versioned", entityType));
    }
    checkUrnKeyField(spec, policy.getUrnKeyField(), errors);
    for (String aspect : policy.getExcludedAspects()) {
      if (spec.getAspectSpec(aspect) == null) {
        errors.add(String.format("excludedAspects: %s is not an aspect of %s", aspect, entityType));
      } else if (aspect.equals(spec.getKeyAspectName())) {
        errors.add(
            String.format(
                "excludedAspects: %s is the key aspect, which every snapshot needs", aspect));
      }
    }
    for (String aspect : policy.getWritableAspects()) {
      if (spec.getAspectSpec(aspect) == null) {
        errors.add(String.format("writableAspects: %s is not an aspect of %s", aspect, entityType));
      } else if (aspect.equals(VERSION_PROPERTIES_ASPECT_NAME)
          || aspect.equals(spec.getKeyAspectName())) {
        errors.add(
            String.format(
                "writableAspects: %s can't be writable; it defines the snapshot", aspect));
      }
    }
    checkIncludedRelationships(spec, policy, errors);
    if (policy.hasColumns()) {
      if (!spec.hasAspect(SCHEMA_METADATA_ASPECT_NAME)) {
        errors.add(
            String.format(
                "columns: %s has no schemaMetadata aspect, so it has no columns", entityType));
      }
      final EntitySpec schemaField = registry.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME);
      for (String aspect : policy.getColumns().getExcludedAspects()) {
        if (schemaField.getAspectSpec(aspect) == null) {
          errors.add(
              String.format("columns.excludedAspects: %s is not an aspect of schemaField", aspect));
        } else if (aspect.equals(schemaField.getKeyAspectName())) {
          errors.add(
              String.format(
                  "columns.excludedAspects: %s is the key aspect, which every column copy needs",
                  aspect));
        }
      }
    }
  }

  /**
   * A snapshot may only keep edges its copied aspects can draw, and never lineage: lineage between
   * snapshots would mix them into the live lineage graph. VersionOf is always kept, so listing it
   * is a mistake.
   */
  private static void checkIncludedRelationships(
      @Nonnull EntitySpec spec,
      @Nonnull EntitySnapshotPolicy policy,
      @Nonnull List<String> errors) {
    final Map<String, Boolean> copiedRelationships = copiedRelationships(spec, policy);
    for (String relationship : policy.getIncludedRelationships()) {
      final Boolean isLineage = copiedRelationships.get(relationship);
      if (VERSION_OF_RELATIONSHIP_NAME.equals(relationship)) {
        errors.add("includedRelationships: VersionOf is always kept; don't list it");
      } else if (isLineage == null) {
        errors.add(
            String.format(
                "includedRelationships: no aspect %s copies to a snapshot declares %s",
                spec.getName(), relationship));
      } else if (isLineage) {
        errors.add(
            String.format(
                "includedRelationships: %s is a lineage relationship, which a snapshot can't keep",
                relationship));
      }
    }
  }

  /**
   * The relationships the aspects a snapshot copies declare, each mapped to whether it is lineage.
   * A name that is lineage on any field counts as lineage.
   */
  @Nonnull
  private static Map<String, Boolean> copiedRelationships(
      @Nonnull EntitySpec spec, @Nonnull EntitySnapshotPolicy policy) {
    final Set<String> excluded = new HashSet<>(VersionSnapshotPolicy.IMPLICIT_EXCLUDED_ASPECTS);
    excluded.addAll(policy.getExcludedAspects());
    final Map<String, Boolean> relationships = new HashMap<>();
    for (AspectSpec aspect : spec.getAspectSpecs()) {
      final boolean isCopied = !aspect.isTimeseries() && !excluded.contains(aspect.getName());
      if (isCopied) {
        for (RelationshipFieldSpec field : aspect.getRelationshipFieldSpecs()) {
          relationships.merge(
              field.getRelationshipName(), field.isLineageRelationship(), Boolean::logicalOr);
        }
      }
    }
    return relationships;
  }

  private static void checkUrnKeyField(
      @Nonnull EntitySpec spec, @Nonnull String urnKeyField, @Nonnull List<String> errors) {
    if (urnKeyField.isBlank()) {
      errors.add("urnKeyField: required");
      return;
    }
    final RecordDataSchema keySchema = spec.getKeyAspectSpec().getPegasusSchema();
    final RecordDataSchema.Field field = keySchema.getField(urnKeyField);
    if (field == null) {
      errors.add(
          String.format(
              "urnKeyField: %s is not a field of %s (fields: %s)",
              urnKeyField,
              spec.getKeyAspectName(),
              keySchema.getFields().stream()
                  .map(RecordDataSchema.Field::getName)
                  .collect(Collectors.joining(", "))));
      return;
    }
    if (!isPlainString(field)) {
      errors.add(
          String.format(
              "urnKeyField: %s.%s is not a plain string (URNs and enums can't hold a label)",
              spec.getKeyAspectName(), urnKeyField));
    }
  }

  /**
   * True for a string field that isn't a URN typeref; enums and URNs can't take a {@code ~label}.
   *
   * @param field a field of a key aspect
   */
  public static boolean isPlainString(@Nonnull RecordDataSchema.Field field) {
    DataSchema type = field.getType();
    if (type instanceof TyperefDataSchema typeref) {
      if (typeref.getName().endsWith("Urn")) {
        return false;
      }
      type = typeref.getDereferencedDataSchema();
    }
    return type.getType() == DataSchema.Type.STRING;
  }
}
