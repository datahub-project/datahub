package com.linkedin.metadata.entity.versioning.policy;

import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SNAPSHOT_GLOBAL_POLICY_ID;

import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.GlobalSnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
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
