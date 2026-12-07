package com.linkedin.metadata.entity.versioning.policy;

import static com.linkedin.metadata.Constants.VERSION_SNAPSHOT_GLOBAL_POLICY_ID;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.linkedin.data.schema.validation.CoercionMode;
import com.linkedin.data.schema.validation.RequiredMode;
import com.linkedin.data.schema.validation.UnrecognizedFieldMode;
import com.linkedin.data.schema.validation.ValidateDataAgainstSchema;
import com.linkedin.data.schema.validation.ValidationOptions;
import com.linkedin.data.schema.validation.ValidationResult;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.GlobalSnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.ResourcePatternResolver;

/**
 * The default version snapshot policies, read once from YAML: the classpath file {@code
 * boot/version_snapshot_policies.yaml}, then the optional classpath overlay {@code
 * boot/version_snapshot_policies_overlay.yaml}, then every YAML file under the plugin path. A later
 * entry replaces an earlier one with the same policy id.
 *
 * <p>Nothing here is written to storage. A stored {@code versionSnapshotPolicy} for a type replaces
 * that type's default entirely, so a changed default reaches every type nobody overrode on the next
 * deploy.
 */
@Slf4j
public class VersionSnapshotPolicyDefaults {

  static final String DEFAULT_RESOURCE = "classpath:boot/version_snapshot_policies.yaml";
  static final String OVERLAY_RESOURCE = "classpath:boot/version_snapshot_policies_overlay.yaml";
  private static final List<String> PLUGIN_EXTENSIONS = List.of("yaml", "yml");
  private static final String GLOBAL_FIELD = "global";
  private static final String ENTITIES_FIELD = "entities";
  private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());
  private static final ValidationOptions STRICT_VALIDATION =
      new ValidationOptions(
          RequiredMode.CAN_BE_ABSENT_IF_HAS_DEFAULT,
          CoercionMode.NORMAL,
          UnrecognizedFieldMode.DISALLOW);

  private final Map<String, VersionSnapshotPolicyInfo> policies;

  /**
   * @param resolver resolves the classpath files and the plugin path files
   * @param pluginPath directory searched recursively for overlay YAML files; empty for none
   * @throws UncheckedIOException when a file can't be read or isn't YAML
   */
  public VersionSnapshotPolicyDefaults(
      @Nonnull final ResourcePatternResolver resolver, @Nonnull final String pluginPath) {
    final Map<String, VersionSnapshotPolicyInfo> loaded = new LinkedHashMap<>();
    try {
      loaded.putAll(parse(resolver.getResource(DEFAULT_RESOURCE)));
      loaded.putAll(parse(resolver.getResource(OVERLAY_RESOURCE)));
      if (!pluginPath.isEmpty()) {
        // One pattern per extension: AntPathMatcher reads {yaml,yml} as a URI template variable
        // that matches any extension, not as a brace alternation.
        for (String extension : PLUGIN_EXTENSIONS) {
          for (Resource resource :
              resolver.getResources("file:" + pluginPath + "/**/*." + extension)) {
            loaded.putAll(parse(resource));
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Could not read the default version snapshot policies", e);
    }
    this.policies = Collections.unmodifiableMap(loaded);
    log.info("Loaded {} default version snapshot policies: {}", policies.size(), policies.keySet());
  }

  /**
   * The default policy keyed {@code id}.
   *
   * @param id an entity type, or {@code global}
   */
  @Nonnull
  public Optional<VersionSnapshotPolicyInfo> get(@Nonnull final String id) {
    return Optional.ofNullable(policies.get(id));
  }

  /** Every default policy by id, in load order. */
  @Nonnull
  public Map<String, VersionSnapshotPolicyInfo> all() {
    return policies;
  }

  private static Map<String, VersionSnapshotPolicyInfo> parse(@Nonnull final Resource resource)
      throws IOException {
    final Map<String, VersionSnapshotPolicyInfo> result = new LinkedHashMap<>();
    if (!resource.exists()) {
      return result;
    }
    final JsonNode root = YAML_MAPPER.readTree(resource.getInputStream());
    if (root == null || root.isNull() || root.isMissingNode()) {
      return result;
    }
    if (!root.isObject()) {
      throw new IllegalArgumentException(
          String.format(
              "Version snapshot policy file %s must be a map with global and entities keys",
              resource.getDescription()));
    }

    final JsonNode global = root.get(GLOBAL_FIELD);
    requireMapOrAbsent(resource, GLOBAL_FIELD, global);
    if (global != null && !global.isNull()) {
      final VersionSnapshotPolicyInfo info =
          toPolicy(resource, VERSION_SNAPSHOT_GLOBAL_POLICY_ID, global, GlobalSnapshotPolicy.class);
      if (info != null) {
        result.put(VERSION_SNAPSHOT_GLOBAL_POLICY_ID, info);
      }
    }

    final JsonNode entities = root.get(ENTITIES_FIELD);
    requireMapOrAbsent(resource, ENTITIES_FIELD, entities);
    if (entities != null && !entities.isNull()) {
      final Iterator<Map.Entry<String, JsonNode>> fields = entities.fields();
      while (fields.hasNext()) {
        final Map.Entry<String, JsonNode> field = fields.next();
        if (VERSION_SNAPSHOT_GLOBAL_POLICY_ID.equals(field.getKey())) {
          log.error(
              "{}: '{}' is reserved for the global policy and can't be an entity type; skipping.",
              resource.getDescription(),
              field.getKey());
          continue;
        }
        final VersionSnapshotPolicyInfo info =
            toPolicy(resource, field.getKey(), field.getValue(), EntitySnapshotPolicy.class);
        if (info != null) {
          result.put(field.getKey(), info);
        }
      }
    }
    return result;
  }

  /**
   * Fails the load when a top-level section is not a map. A list here (the entity-registry shape)
   * would otherwise drop every policy in it, and GMS would run on the shipped defaults.
   */
  private static void requireMapOrAbsent(
      @Nonnull final Resource resource, @Nonnull final String field, final JsonNode node) {
    if (node != null && !node.isNull() && !node.isObject()) {
      throw new IllegalArgumentException(
          String.format(
              "Version snapshot policy file %s: '%s' must be a map, not a %s",
              resource.getDescription(), field, node.getNodeType().toString().toLowerCase()));
    }
  }

  /** Converts one YAML entry, or returns null (logged) when it doesn't match the model. */
  @Nullable
  private static VersionSnapshotPolicyInfo toPolicy(
      @Nonnull final Resource resource,
      @Nonnull final String id,
      @Nonnull final JsonNode node,
      @Nonnull final Class<? extends RecordTemplate> policyClass) {
    if (!node.isObject()) {
      log.error(
          "{}: version snapshot policy '{}' must be a map; skipping.",
          resource.getDescription(),
          id);
      return null;
    }
    final RecordTemplate policy = RecordUtils.toRecordTemplate(policyClass, node.toString());
    final ValidationResult validation =
        ValidateDataAgainstSchema.validate(policy, STRICT_VALIDATION);
    if (!validation.isValid()) {
      log.error(
          "{}: version snapshot policy '{}' does not match {}; skipping. {}",
          resource.getDescription(),
          id,
          policyClass.getSimpleName(),
          validation.getMessages());
      return null;
    }
    final VersionSnapshotPolicyInfo.Policy union =
        policy instanceof GlobalSnapshotPolicy
            ? VersionSnapshotPolicyInfo.Policy.create((GlobalSnapshotPolicy) policy)
            : VersionSnapshotPolicyInfo.Policy.create((EntitySnapshotPolicy) policy);
    return new VersionSnapshotPolicyInfo().setPolicy(union);
  }
}
