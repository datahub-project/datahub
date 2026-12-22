package com.linkedin.metadata.entity.versioning.policy;

import static com.linkedin.metadata.Constants.VERSION_SNAPSHOT_GLOBAL_POLICY_ID;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.core.JsonParser;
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
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.EntitySnapshotPolicy;
import com.linkedin.versionset.GlobalSnapshotPolicy;
import com.linkedin.versionset.VersionSnapshotPolicyInfo;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.ResourcePatternResolver;

/**
 * The default version snapshot policies, read once from YAML: the classpath file {@code
 * boot/version_snapshot_policies.yaml}, then the optional classpath overlay {@code
 * boot/version_snapshot_policies_overlay.yaml}, then every {@code .yaml} and {@code .yml} file
 * under the plugin path. A later entry replaces an earlier one with the same policy id.
 *
 * <p>Every entry is checked at load against the policy model and the entity registry, and all
 * problems of a file are reported together. A problem in the shipped file or the overlay fails
 * startup, since both ship with the image. A plugin file with any problem is logged and ignored as
 * a whole, so a half-applied file never changes some types and not others; the types it names are
 * remembered as rejected (every type, when its ids can't be read), so a snapshot of one fails with
 * INVALID_SNAPSHOT_POLICY instead of quietly using the shipped default. A type some valid plugin
 * file defines is never reported as rejected, whatever the file order: its default is the one the
 * operator configured. The global policy doesn't feed any type's snapshot rule, so a rejected
 * global entry fails only the types its file names.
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
  private static final Set<String> TOP_LEVEL_FIELDS = Set.of(GLOBAL_FIELD, ENTITIES_FIELD);
  private static final String EVERY_TYPE = "*";
  // A repeated key would otherwise silently replace the earlier value, e.g. drop a deny list.
  private static final ObjectMapper YAML_MAPPER =
      new ObjectMapper(new YAMLFactory()).enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
  private static final ValidationOptions STRICT_VALIDATION =
      new ValidationOptions(
          RequiredMode.CAN_BE_ABSENT_IF_HAS_DEFAULT,
          CoercionMode.NORMAL,
          UnrecognizedFieldMode.DISALLOW);

  private final Map<String, VersionSnapshotPolicyInfo> policies;

  /**
   * Rejected plugin files by each policy id they name, or under {@link #EVERY_TYPE} when their ids
   * couldn't be read.
   */
  private final Map<String, String> rejectedFiles = new LinkedHashMap<>();

  /** Ids defined by a plugin file that loaded; these are never reported as rejected. */
  private final Set<String> pluginIds = new HashSet<>();

  /**
   * @param resolver resolves the classpath files and the plugin path files
   * @param pluginPath directory searched recursively for {@code .yaml} and {@code .yml} files;
   *     empty for none
   * @param entityRegistry the registry every entry must fit
   * @throws IllegalArgumentException when the shipped file or the overlay has any problem
   * @throws UncheckedIOException when the plugin path can't be listed
   */
  public VersionSnapshotPolicyDefaults(
      @Nonnull final ResourcePatternResolver resolver,
      @Nonnull final String pluginPath,
      @Nonnull final EntityRegistry entityRegistry) {
    final Map<String, VersionSnapshotPolicyInfo> loaded = new LinkedHashMap<>();
    loaded.putAll(loadBundled(resolver.getResource(DEFAULT_RESOURCE), entityRegistry));
    loaded.putAll(loadBundled(resolver.getResource(OVERLAY_RESOURCE), entityRegistry));
    if (!pluginPath.isEmpty() && !Files.isDirectory(Path.of(pluginPath))) {
      log.error(
          "Version snapshot policy plugin path {} is not a directory; snapshots of every type"
              + " without a stored policy fail until it is fixed.",
          pluginPath);
      rejectedFiles.put(EVERY_TYPE, pluginPath);
    }
    for (Resource resource : pluginResources(resolver, pluginPath)) {
      loaded.putAll(loadPlugin(resource, entityRegistry));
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

  /**
   * The rejected plugin file that would have defined {@code entityType}'s policy, if any. Such a
   * type has no trustworthy default, so snapshot create must fail rather than use another one.
   */
  @Nonnull
  public Optional<String> rejectedPolicyFile(@Nonnull final String entityType) {
    if (pluginIds.contains(entityType)) {
      return Optional.empty();
    }
    return Optional.ofNullable(rejectedFiles.get(entityType))
        .or(() -> Optional.ofNullable(rejectedFiles.get(EVERY_TYPE)));
  }

  /** Every default policy by id, in load order. */
  @Nonnull
  public Map<String, VersionSnapshotPolicyInfo> all() {
    return policies;
  }

  /**
   * The policies of one file, every problem found in it (one message per problem), and the ids of
   * every entry it names, valid or not.
   */
  record PolicyFile(
      @Nonnull String source,
      @Nonnull Map<String, VersionSnapshotPolicyInfo> policies,
      @Nonnull List<String> problems,
      @Nonnull Set<String> namedIds) {

    @Nonnull
    String describeProblems() {
      return String.format(
          "Version snapshot policy file %s has %d problem(s):%n  %s",
          source, problems.size(), String.join(String.format("%n  "), problems));
    }
  }

  /**
   * Plugin path patterns use AntPathMatcher, which reads {@code {a,b}} as a URI template variable
   * rather than a brace alternation, so each extension gets its own pattern. The files are sorted
   * by path so that when two files define the same id, the same one wins on every pod.
   */
  @Nonnull
  private static List<Resource> pluginResources(
      @Nonnull final ResourcePatternResolver resolver, @Nonnull final String pluginPath) {
    if (pluginPath.isEmpty()) {
      return List.of();
    }
    final List<Resource> resources = new ArrayList<>();
    for (String extension : PLUGIN_EXTENSIONS) {
      try {
        resources.addAll(
            List.of(resolver.getResources("file:" + pluginPath + "/**/*." + extension)));
      } catch (IOException e) {
        throw new UncheckedIOException(
            "Could not list the version snapshot policy plugin path " + pluginPath, e);
      }
    }
    resources.sort(Comparator.comparing(Resource::getDescription));
    return resources;
  }

  @Nonnull
  private static Map<String, VersionSnapshotPolicyInfo> loadBundled(
      @Nonnull final Resource resource, @Nonnull final EntityRegistry entityRegistry) {
    final PolicyFile file = read(resource, entityRegistry);
    if (!file.problems().isEmpty()) {
      throw new IllegalArgumentException(file.describeProblems());
    }
    return file.policies();
  }

  @Nonnull
  private Map<String, VersionSnapshotPolicyInfo> loadPlugin(
      @Nonnull final Resource resource, @Nonnull final EntityRegistry entityRegistry) {
    final PolicyFile file = read(resource, entityRegistry);
    if (!file.problems().isEmpty()) {
      log.error(
          "{}\nNone of its policies are loaded, and snapshots of the types it names fail until it"
              + " is fixed.",
          file.describeProblems());
      rememberRejected(file);
      return Map.of();
    }
    pluginIds.addAll(file.policies().keySet());
    return file.policies();
  }

  private void rememberRejected(@Nonnull final PolicyFile file) {
    final Set<String> ids = file.namedIds().isEmpty() ? Set.of(EVERY_TYPE) : file.namedIds();
    ids.forEach(id -> rejectedFiles.putIfAbsent(id, file.source()));
  }

  /** Reads one file, collecting every problem instead of stopping at the first. */
  @Nonnull
  static PolicyFile read(
      @Nonnull final Resource resource, @Nonnull final EntityRegistry entityRegistry) {
    final PolicyFile file =
        new PolicyFile(
            resource.getDescription(), new LinkedHashMap<>(), new ArrayList<>(), new HashSet<>());
    if (!resource.exists()) {
      return file;
    }
    final JsonNode root;
    try {
      root = YAML_MAPPER.readTree(resource.getInputStream());
    } catch (IOException e) {
      file.problems().add("file: can't be read as YAML: " + e.getMessage());
      return file;
    }
    if (isAbsent(root)) {
      return file;
    }
    if (!root.isObject()) {
      file.problems().add("file: must be a map with global and entities keys");
      return file;
    }
    root.fieldNames()
        .forEachRemaining(
            name -> {
              if (!TOP_LEVEL_FIELDS.contains(name)) {
                file.problems().add(name + ": unknown key; expected global or entities");
              }
            });
    readGlobal(root.get(GLOBAL_FIELD), entityRegistry, file);
    readEntities(root.get(ENTITIES_FIELD), entityRegistry, file);
    return file;
  }

  private static void readGlobal(
      @Nullable final JsonNode global,
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final PolicyFile file) {
    if (isAbsent(global)) {
      return;
    }
    file.namedIds().add(VERSION_SNAPSHOT_GLOBAL_POLICY_ID);
    addIfValid(
        GLOBAL_FIELD,
        VERSION_SNAPSHOT_GLOBAL_POLICY_ID,
        global,
        GlobalSnapshotPolicy.class,
        entityRegistry,
        file);
  }

  private static void readEntities(
      @Nullable final JsonNode entities,
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final PolicyFile file) {
    if (isAbsent(entities)) {
      return;
    }
    // A list here (the entity-registry shape) would otherwise drop every policy in it.
    if (!entities.isObject()) {
      file.problems().add(ENTITIES_FIELD + ": " + notAMap(entities));
      return;
    }
    entities
        .fields()
        .forEachRemaining(
            field -> readEntity(field.getKey(), field.getValue(), entityRegistry, file));
  }

  private static void readEntity(
      @Nonnull final String entityType,
      @Nonnull final JsonNode node,
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final PolicyFile file) {
    final String entry = ENTITIES_FIELD + "." + entityType;
    file.namedIds().add(entityType);
    if (VERSION_SNAPSHOT_GLOBAL_POLICY_ID.equals(entityType)) {
      file.problems()
          .add(
              entry
                  + ": reserved for the global policy, which goes under the top-level global key");
      return;
    }
    addIfValid(entry, entityType, node, EntitySnapshotPolicy.class, entityRegistry, file);
  }

  /**
   * Adds the entry when it matches the policy model and fits the registry (which also rejects an
   * entity type the registry doesn't know); otherwise records each of its problems.
   *
   * @param entry where the entry sits in the file, for messages
   * @param id the policy id: an entity type, or the global id
   */
  private static void addIfValid(
      @Nonnull final String entry,
      @Nonnull final String id,
      @Nonnull final JsonNode node,
      @Nonnull final Class<? extends RecordTemplate> policyClass,
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final PolicyFile file) {
    final List<String> problems = new ArrayList<>();
    final VersionSnapshotPolicyInfo info = toPolicy(node, policyClass, problems);
    if (info != null) {
      problems.addAll(VersionSnapshotPolicyChecks.check(id, info, entityRegistry));
    }
    if (problems.isEmpty()) {
      file.policies().put(id, info);
    } else {
      problems.forEach(problem -> file.problems().add(entry + ": " + problem));
    }
  }

  /** Converts one YAML entry, or returns null after recording why it doesn't match the model. */
  @Nullable
  private static VersionSnapshotPolicyInfo toPolicy(
      @Nonnull final JsonNode node,
      @Nonnull final Class<? extends RecordTemplate> policyClass,
      @Nonnull final List<String> problems) {
    if (!node.isObject()) {
      problems.add(notAMap(node));
      return null;
    }
    final RecordTemplate policy = RecordUtils.toRecordTemplate(policyClass, node.toString());
    final ValidationResult validation =
        ValidateDataAgainstSchema.validate(policy, STRICT_VALIDATION);
    if (!validation.isValid()) {
      validation
          .getMessages()
          .forEach(
              message ->
                  problems.add(
                      String.format(
                          "does not match %s: %s", policyClass.getSimpleName(), message)));
      return null;
    }
    final VersionSnapshotPolicyInfo.Policy union =
        policy instanceof GlobalSnapshotPolicy
            ? VersionSnapshotPolicyInfo.Policy.create((GlobalSnapshotPolicy) policy)
            : VersionSnapshotPolicyInfo.Policy.create((EntitySnapshotPolicy) policy);
    return new VersionSnapshotPolicyInfo().setPolicy(union);
  }

  private static boolean isAbsent(@Nullable final JsonNode node) {
    return node == null || node.isNull() || node.isMissingNode();
  }

  @Nonnull
  private static String notAMap(@Nonnull final JsonNode node) {
    return "must be a map, not a " + node.getNodeType().toString().toLowerCase();
  }
}
