package com.linkedin.metadata.models.registry.check;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.linkedin.metadata.models.registry.ProtectedNames;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.check.RegistryFile.EntityEntry;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The PR check that guards removals from the core {@code entity-registry.yml}. It compares the
 * change's file with the base branch's and fails when:
 *
 * <ol>
 *   <li>an entity type is removed without an entity tombstone;
 *   <li>an aspect is removed from an entity type without a tombstone that covers it;
 *   <li>a tombstone is removed, because tombstones are permanent;
 *   <li>a protected name is tombstoned, see {@link ProtectedNames};
 *   <li>a tombstone is added on a release branch, see {@link #RELEASE_BRANCH};
 *   <li>a bootstrap MCP template still names a retired entity type, or a retired aspect of one;
 *   <li>an {@code @aspectMapping} still names an aspect that a tombstone covers and that no entity
 *       type registers any more.
 * </ol>
 *
 * <p>There is no override: every removal needs a tombstone, including the revert of an addition
 * that was never released. Schema-version tooling ignores deleted files, so this check is the gate.
 */
final class RegistryRemovalCheck {

  static final String CORE_REGISTRY_PATH = "metadata-models/src/main/resources/entity-registry.yml";

  enum Kind {
    ENTITY_REMOVED,
    ASPECT_REMOVED,
    TOMBSTONE_REMOVED,
    TOMBSTONE_ADDED_ON_RELEASE_BRANCH,
    PROTECTED_NAME_RETIRED,
    RETIRED_NAME_REUSED,
    TEMPLATE_NAMES_RETIRED,
    ASPECT_MAPPING_NAMES_RETIRED,
    UNREADABLE_FILE
  }

  /**
   * One failure.
   *
   * @param name the entity type or aspect the failure is about
   * @param message the line to print: the file, the name and the fix
   */
  record Failure(@Nonnull Kind kind, @Nonnull String name, @Nonnull String message) {}

  /** A file of the change, by its path from the repository root. */
  record SourceFile(@Nonnull String path, @Nonnull String content) {}

  /**
   * A base ref that names a release or hotfix branch, local or remote: {@code releases/v2.5.0},
   * {@code origin/hotfixes/v2.4.0}, {@code refs/remotes/origin/releases/v2.5.0}. The retired
   * cleanup counts releases by major.minor and treats a patch as a hotfix of the same release, so a
   * tombstone that first ships in a hotfix would count as if its release had shipped it.
   */
  static final Pattern RELEASE_BRANCH =
      Pattern.compile("(?:refs/heads/|refs/remotes/[^/]+/|[^/]+/)?(?:releases|hotfixes)/.+");

  /** Entity type and aspect names. Anything else, such as a template placeholder, isn't checked. */
  private static final Pattern PLAIN_NAME = Pattern.compile("[A-Za-z][A-Za-z0-9_]*");

  /**
   * A Mustache tag that renders as nothing: a section's opening or closing tag, a comment, a
   * partial or a delimiter change. Its content can't contain a closing brace, so one match never
   * spans two tags; it can span lines, as a multi-line comment does.
   */
  private static final Pattern SILENT_TAG = Pattern.compile("\\{\\{[#^/!>=][^}]*}}");

  /** A Mustache tag that renders as a value, such as {@code {{&auditStamp}}}. */
  private static final Pattern VALUE_TAG = Pattern.compile("\\{\\{\\{[^}]*}}}|\\{\\{[^}]*}}");

  /** Stands in for a tag while lines are sorted out; YAML templates never contain it. */
  private static final char TAG_MARK = '\u0000';

  private static final Pattern TAGS_ONLY_LINE =
      Pattern.compile("\\s*(?:" + Pattern.quote(String.valueOf(TAG_MARK)) + "\\s*)+");

  /** What a tag inside a line becomes before parsing: a scalar that is never a plain name. */
  private static final String MUSTACHE_PLACEHOLDER = "<template>";

  private static final String BLOCK_QUOTE = "\"\"\"";

  private static final Pattern ASPECT_MAPPING =
      Pattern.compile("@aspectMapping\\s*\\(\\s*aspects\\s*:\\s*\\[([^]]*)]");

  /** A quoted name, not a quote escaped inside a string such as a description. */
  private static final Pattern QUOTED_NAME = Pattern.compile("(?<!\\\\)\"([^\"\\\\]*)\"");

  private RegistryRemovalCheck() {}

  /**
   * Every failure, in a stable order: the registry's, then each template's, then each GraphQL
   * file's.
   *
   * @param base the core registry file at the merge base, {@link RegistryFile#EMPTY} if it didn't
   *     exist there
   * @param pr the change's core registry file
   * @param releaseBranch whether the change targets a release or hotfix branch, where no tombstone
   *     may be added
   */
  @Nonnull
  static List<Failure> check(
      @Nonnull final RegistryFile base,
      @Nonnull final RegistryFile pr,
      final boolean releaseBranch,
      @Nonnull final List<SourceFile> bootstrapTemplates,
      @Nonnull final List<SourceFile> graphqlFiles) {
    final Set<Failure> failures = new LinkedHashSet<>();
    checkRemovedNames(base, pr, failures);
    checkRemovedTombstones(base.retired(), pr.retired(), failures);
    if (releaseBranch) {
      checkAddedTombstones(base.retired(), pr.retired(), failures);
    }
    checkProtectedNames(base, pr, failures);
    checkRetiredNamesReused(pr, failures);
    for (final SourceFile template : bootstrapTemplates) {
      checkTemplate(template, pr.retired(), failures);
    }
    final Set<String> retiredEverywhere = aspectsRetiredEverywhere(base, pr);
    for (final SourceFile graphql : graphqlFiles) {
      checkAspectMappings(graphql, retiredEverywhere, failures);
    }
    return List.copyOf(failures);
  }

  private static void checkRemovedNames(
      @Nonnull final RegistryFile base,
      @Nonnull final RegistryFile pr,
      @Nonnull final Set<Failure> failures) {
    final RetiredNames retired = pr.retired();
    for (final EntityEntry baseEntity : base.entities().values()) {
      final String entityType = baseEntity.name();
      final EntityEntry prEntity = pr.entity(entityType);
      if (prEntity == null) {
        // Its aspects aren't listed too: an entity tombstone covers them all.
        if (!retired.isRetired(entityType)) {
          // A protected name's tombstone would only trade this failure for a protected-name one.
          final String fix =
              ProtectedNames.isProtectedEntityType(entityType)
                  ? "It is protected (ProtectedNames), so it can't be retired. Fix: restore its"
                      + " entry."
                  : "Fix: add it under retired.entities, or restore its entry.";
          failures.add(
              registryFailure(
                  Kind.ENTITY_REMOVED,
                  entityType,
                  String.format(
                      "entity type '%s' was removed without a tombstone. %s", entityType, fix)));
        }
        continue;
      }
      for (final String aspect : baseEntity.aspects()) {
        if (prEntity.aspects().contains(aspect)) {
          continue;
        }
        // A re-cased aspect is stored under another name, so its data is left behind. A tombstone
        // can't cover it: names match in any case, so GMS would see the aspect both attached and
        // retired, and refuse to start.
        final String recased =
            prEntity.aspects().stream()
                .filter(name -> RetiredNames.key(name).equals(RetiredNames.key(aspect)))
                .findFirst()
                .orElse(null);
        if (recased != null) {
          failures.add(
              registryFailure(
                  Kind.ASPECT_REMOVED,
                  aspect,
                  String.format(
                      "aspect '%s' of entity type '%s' was re-cased to '%s'. Its stored data is"
                          + " keyed by the old spelling, and a tombstone can't retire a name that"
                          + " is still registered in another case. Fix: restore the spelling"
                          + " '%s'.",
                      aspect, entityType, recased, aspect)));
          continue;
        }
        if (retired.isRetired(entityType, aspect)) {
          continue;
        }
        final String fix =
            ProtectedNames.isProtectedAspect(aspect, baseEntity.keyAspect())
                ? "It is protected, as status or the entity type's key aspect, so it can't be"
                    + " retired. Fix: restore it."
                : String.format(
                    "Fix: restore it, or retire it: on a checkout that still has the aspect and"
                        + " its PDL, such as the base branch, run ./gradlew"
                        + " :entity-registry:retiredAspectTombstone -Pentity=%s -Paspect=%s and"
                        + " add the entry it prints under retired.aspects.",
                    entityType, aspect);
        failures.add(
            registryFailure(
                Kind.ASPECT_REMOVED,
                aspect,
                String.format(
                    "aspect '%s' was removed from entity type '%s' without a tombstone. %s",
                    aspect, entityType, fix)));
      }
    }
  }

  /**
   * A name the change's registry both registers and retires: a new entity type or aspect that
   * reuses a tombstone's name. GMS refuses to start with such a registry. A name an earlier check
   * already reported, such as a re-cased aspect or a protected key aspect, isn't reported again.
   */
  private static void checkRetiredNamesReused(
      @Nonnull final RegistryFile pr, @Nonnull final Set<Failure> failures) {
    final RetiredNames retired = pr.retired();
    final Set<String> reported =
        failures.stream()
            .map(failure -> RetiredNames.key(failure.name()))
            .collect(Collectors.toSet());
    for (final EntityEntry entity : pr.entities().values()) {
      if (reported.contains(RetiredNames.key(entity.name()))) {
        continue;
      }
      if (retired.isRetired(entity.name())) {
        failures.add(
            registryFailure(
                Kind.RETIRED_NAME_REUSED,
                entity.name(),
                String.format(
                    "entity type '%s' is registered, but a tombstone retires it, and a retired"
                        + " name can't be reused. Fix: give the entity type another name.",
                    entity.name())));
        continue;
      }
      for (final String aspect : entity.aspects()) {
        if (!reported.contains(RetiredNames.key(aspect))
            && retired.isRetired(entity.name(), aspect)) {
          failures.add(
              registryFailure(
                  Kind.RETIRED_NAME_REUSED,
                  aspect,
                  String.format(
                      "aspect '%s' is attached to entity type '%s', but a tombstone retires it,"
                          + " and a retired name can't be reused. Fix: give the aspect another"
                          + " name.",
                      aspect, entity.name())));
        }
      }
    }
  }

  private static void checkRemovedTombstones(
      @Nonnull final RetiredNames base,
      @Nonnull final RetiredNames pr,
      @Nonnull final Set<Failure> failures) {
    for (final RetiredEntity entity : base.getEntities()) {
      if (!pr.isRetired(entity.getName())) {
        failures.add(
            registryFailure(
                Kind.TOMBSTONE_REMOVED,
                entity.getName(),
                String.format(
                    "the tombstone of entity type '%s' was removed, and tombstones are permanent."
                        + " Fix: restore it under retired.entities.",
                    entity.getName())));
      }
    }
    for (final RetiredAspect aspect : base.getAspects()) {
      if (pr.getAspectOrigins(aspect.getEntity(), aspect.getName()).isEmpty()) {
        failures.add(
            registryFailure(
                Kind.TOMBSTONE_REMOVED,
                aspect.getName(),
                String.format(
                    "the tombstone of aspect '%s' of entity type '%s' was removed, and tombstones"
                        + " are permanent. Fix: restore it under retired.aspects.",
                    aspect.getName(), aspect.getEntity())));
      }
    }
  }

  private static void checkAddedTombstones(
      @Nonnull final RetiredNames base,
      @Nonnull final RetiredNames pr,
      @Nonnull final Set<Failure> failures) {
    for (final RetiredEntity entity : pr.getEntities()) {
      if (!base.isRetired(entity.getName())) {
        failures.add(
            registryFailure(
                Kind.TOMBSTONE_ADDED_ON_RELEASE_BRANCH,
                entity.getName(),
                String.format(
                    "entity type '%s' is retired on a release branch. A tombstone must first ship"
                        + " in a release made from master, not in a hotfix. Fix: retire it on"
                        + " master and restore its entry here.",
                    entity.getName())));
      }
    }
    for (final RetiredAspect aspect : pr.getAspects()) {
      if (base.getAspectOrigins(aspect.getEntity(), aspect.getName()).isEmpty()) {
        failures.add(
            registryFailure(
                Kind.TOMBSTONE_ADDED_ON_RELEASE_BRANCH,
                aspect.getName(),
                String.format(
                    "aspect '%s' of entity type '%s' is retired on a release branch. A tombstone"
                        + " must first ship in a release made from master, not in a hotfix."
                        + " Fix: retire it on master and restore its entry here.",
                    aspect.getName(), aspect.getEntity())));
      }
    }
  }

  private static void checkProtectedNames(
      @Nonnull final RegistryFile base,
      @Nonnull final RegistryFile pr,
      @Nonnull final Set<Failure> failures) {
    for (final RetiredEntity entity : pr.retired().getEntities()) {
      if (ProtectedNames.isProtectedEntityType(entity.getName())) {
        failures.add(
            registryFailure(
                Kind.PROTECTED_NAME_RETIRED,
                entity.getName(),
                String.format(
                    "entity type '%s' is protected (ProtectedNames), so it can't be retired. Fix:"
                        + " remove it from retired.entities and restore its entry.",
                    entity.getName())));
      }
    }
    for (final RetiredAspect aspect : pr.retired().getAspects()) {
      if (ProtectedNames.isProtectedAspect(aspect.getName(), keyAspectOf(base, pr, aspect))) {
        failures.add(
            registryFailure(
                Kind.PROTECTED_NAME_RETIRED,
                aspect.getName(),
                String.format(
                    "aspect '%s' of entity type '%s' is protected, as status or the entity type's"
                        + " key aspect, so it can't be retired. Fix: remove it from"
                        + " retired.aspects and restore it.",
                    aspect.getName(), aspect.getEntity())));
      }
    }
  }

  /** The key aspect the base registers for the entity type, else the change's. */
  @Nullable
  private static String keyAspectOf(
      @Nonnull final RegistryFile base,
      @Nonnull final RegistryFile pr,
      @Nonnull final RetiredAspect aspect) {
    final EntityEntry baseEntity = base.entity(aspect.getEntity());
    if (baseEntity != null) {
      return baseEntity.keyAspect();
    }
    final EntityEntry prEntity = pr.entity(aspect.getEntity());
    return prEntity == null ? null : prEntity.keyAspect();
  }

  private static void checkTemplate(
      @Nonnull final SourceFile template,
      @Nonnull final RetiredNames retired,
      @Nonnull final Set<Failure> failures) {
    final List<JsonNode> documents;
    try {
      documents = parseTemplate(template.content());
    } catch (IOException e) {
      failures.add(
          new Failure(
              Kind.UNREADABLE_FILE,
              template.path(),
              String.format(
                  "%s: can't be parsed as YAML, so this check can't read it (%s). Fix: make it"
                      + " valid YAML.",
                  template.path(), firstLine(e.getMessage()))));
      return;
    }
    for (final JsonNode document : documents) {
      walk(document, node -> checkMcp(template.path(), node, retired, failures));
    }
  }

  /**
   * The template's YAML documents. Mustache tags are rendered at bootstrap, so tags that render as
   * nothing are removed, a line of only value tags is dropped, and any other value tag becomes a
   * placeholder that is never a plain name. What a section encloses stays, whether its tags stand
   * on their own lines or not, so its MCPs are checked.
   */
  @Nonnull
  private static List<JsonNode> parseTemplate(@Nonnull final String content) throws IOException {
    final String rendered = SILENT_TAG.matcher(content).replaceAll("");
    final String marked =
        VALUE_TAG.matcher(rendered).replaceAll(Matcher.quoteReplacement(String.valueOf(TAG_MARK)));
    final String yaml =
        marked
            .lines()
            .map(
                line ->
                    TAGS_ONLY_LINE.matcher(line).matches()
                        ? ""
                        : line.replace(String.valueOf(TAG_MARK), MUSTACHE_PLACEHOLDER))
            .collect(Collectors.joining("\n"));
    try (MappingIterator<JsonNode> iterator =
        RegistryFile.YAML_MAPPER.readerFor(JsonNode.class).readValues(yaml)) {
      return iterator.readAll();
    }
  }

  private static void walk(@Nullable final JsonNode node, @Nonnull final Consumer<JsonNode> visit) {
    if (node == null) {
      return;
    }
    if (node.isObject()) {
      visit.accept(node);
    }
    if (node.isContainerNode()) {
      node.elements().forEachRemaining(child -> walk(child, visit));
    }
  }

  /**
   * Checks any object with {@code entityType}, {@code entityUrn} or {@code aspectName}: an MCP, or
   * a value inside one that names an entity type.
   */
  private static void checkMcp(
      @Nonnull final String path,
      @Nonnull final JsonNode node,
      @Nonnull final RetiredNames retired,
      @Nonnull final Set<Failure> failures) {
    final String aspectName = plainName(node.get("aspectName"));
    // An MCP names its entity type twice; check each type once, keyed by lower-case type.
    final Map<String, NamedEntityType> entityTypes = new LinkedHashMap<>();
    final String entityType = plainName(node.get("entityType"));
    if (entityType != null) {
      entityTypes.put(
          RetiredNames.key(entityType),
          new NamedEntityType(entityType, "entityType " + entityType));
    }
    final JsonNode urn = node.get("entityUrn");
    final String urnEntityType = urnEntityType(urn);
    if (urnEntityType != null) {
      entityTypes.putIfAbsent(
          RetiredNames.key(urnEntityType),
          new NamedEntityType(urnEntityType, "entityUrn " + urn.textValue()));
    }
    for (final NamedEntityType named : entityTypes.values()) {
      if (retired.isRetired(named.entityType())) {
        failures.add(
            new Failure(
                Kind.TEMPLATE_NAMES_RETIRED,
                named.entityType(),
                String.format(
                    "%s: %s names entity type '%s', which %s retires. Fix: remove it from the"
                        + " template.",
                    path, named.field(), named.entityType(), CORE_REGISTRY_PATH)));
      } else if (aspectName != null && retired.isRetired(named.entityType(), aspectName)) {
        failures.add(
            new Failure(
                Kind.TEMPLATE_NAMES_RETIRED,
                aspectName,
                String.format(
                    "%s: an MCP with %s writes aspect '%s', which %s retires from entity type"
                        + " '%s'. Fix: remove the MCPs that write it from the template.",
                    path, named.field(), aspectName, CORE_REGISTRY_PATH, named.entityType())));
      }
    }
  }

  /** An entity type a template names, and the field that names it, for the message. */
  private record NamedEntityType(@Nonnull String entityType, @Nonnull String field) {}

  /**
   * Aspects no entity type of the change registers that a tombstone covers: an aspect tombstone
   * names them, or every entity type the base attached them to is retired. An aspect retired from
   * one entity type but still on another is not one of them. In lower case, because names match in
   * any case, as {@link RetiredNames} matches them.
   */
  @Nonnull
  private static Set<String> aspectsRetiredEverywhere(
      @Nonnull final RegistryFile base, @Nonnull final RegistryFile pr) {
    final RetiredNames retired = pr.retired();
    final Set<String> aspectTombstones =
        retired.getAspects().stream()
            .map(aspect -> RetiredNames.key(aspect.getName()))
            .collect(Collectors.toSet());
    final Set<String> candidates = new LinkedHashSet<>(aspectTombstones);
    for (final RetiredEntity entity : retired.getEntities()) {
      final EntityEntry baseEntity = base.entity(entity.getName());
      if (baseEntity != null) {
        baseEntity.aspects().forEach(aspect -> candidates.add(RetiredNames.key(aspect)));
      }
    }
    final Set<String> result = new LinkedHashSet<>();
    for (final String aspect : candidates) {
      if (!pr.entityTypesAttaching(aspect).isEmpty()) {
        continue;
      }
      final List<String> baseEntityTypes = base.entityTypesAttaching(aspect);
      if (aspectTombstones.contains(aspect)
          || (!baseEntityTypes.isEmpty()
              && baseEntityTypes.stream().allMatch(retired::isRetired))) {
        result.add(aspect);
      }
    }
    return result;
  }

  private static void checkAspectMappings(
      @Nonnull final SourceFile graphql,
      @Nonnull final Set<String> retiredEverywhere,
      @Nonnull final Set<Failure> failures) {
    if (retiredEverywhere.isEmpty()) {
      return;
    }
    final String content = blankCommentsAndBlockStrings(graphql.content());
    final Matcher mapping = ASPECT_MAPPING.matcher(content);
    while (mapping.find()) {
      final Matcher name = QUOTED_NAME.matcher(mapping.group(1));
      while (name.find()) {
        final String aspect = name.group(1);
        if (retiredEverywhere.contains(RetiredNames.key(aspect))) {
          final int line = lineOf(content, mapping.start(1) + name.start());
          failures.add(
              new Failure(
                  Kind.ASPECT_MAPPING_NAMES_RETIRED,
                  aspect,
                  String.format(
                      "%s:%d: @aspectMapping names aspect '%s', which %s retires and no entity"
                          + " type registers any more. Fix: remove it from the @aspectMapping.",
                      graphql.path(), line, aspect, CORE_REGISTRY_PATH)));
        }
      }
    }
  }

  @Nonnull
  private static Failure registryFailure(
      @Nonnull final Kind kind, @Nonnull final String name, @Nonnull final String detail) {
    return new Failure(kind, name, CORE_REGISTRY_PATH + ": " + detail);
  }

  @Nullable
  private static String plainName(@Nullable final JsonNode node) {
    if (node == null || !node.isTextual()) {
      return null;
    }
    final String value = node.textValue();
    return PLAIN_NAME.matcher(value).matches() ? value : null;
  }

  @Nullable
  private static String urnEntityType(@Nullable final JsonNode urn) {
    if (urn == null || !urn.isTextual()) {
      return null;
    }
    final String entityType = RegistryKnowledge.entityTypeOf(urn.textValue());
    return entityType != null && PLAIN_NAME.matcher(entityType).matches() ? entityType : null;
  }

  /**
   * The GraphQL source with its comments and block strings, descriptions among them, replaced by
   * spaces, so a directive quoted there is never read as one. Line breaks stay, so every offset and
   * line number is the same as in the source. Other strings are kept: directive arguments are
   * strings, and a directive quoted in one would need escaped quotes, which no name matches.
   */
  @Nonnull
  private static String blankCommentsAndBlockStrings(@Nonnull final String content) {
    final char[] chars = content.toCharArray();
    int i = 0;
    while (i < chars.length) {
      if (chars[i] == '#') {
        int end = i;
        while (end < chars.length && chars[end] != '\n' && chars[end] != '\r') {
          end++;
        }
        blank(chars, i, end);
        i = end;
      } else if (content.startsWith(BLOCK_QUOTE, i)) {
        int end = i + BLOCK_QUOTE.length();
        while (end < chars.length && !content.startsWith(BLOCK_QUOTE, end)) {
          // An escaped block quote doesn't end the string.
          end += content.startsWith("\\" + BLOCK_QUOTE, end) ? BLOCK_QUOTE.length() + 1 : 1;
        }
        end = Math.min(chars.length, end + BLOCK_QUOTE.length());
        blank(chars, i, end);
        i = end;
      } else if (chars[i] == '"') {
        // Skip the string so a '#' in it isn't taken for a comment.
        int end = i + 1;
        while (end < chars.length && chars[end] != '"' && chars[end] != '\n') {
          end += chars[end] == '\\' ? 2 : 1;
        }
        i = end + 1;
      } else {
        i++;
      }
    }
    return new String(chars);
  }

  private static void blank(@Nonnull final char[] chars, final int start, final int end) {
    for (int i = start; i < end; i++) {
      if (chars[i] != '\n' && chars[i] != '\r') {
        chars[i] = ' ';
      }
    }
  }

  /** The first line of an exception's message, which may be missing. */
  @Nonnull
  static String firstLine(@Nullable final String message) {
    return message == null ? "" : message.lines().findFirst().orElse("");
  }

  private static int lineOf(@Nonnull final String content, final int offset) {
    int line = 1;
    for (int i = 0; i < offset; i++) {
      if (content.charAt(i) == '\n') {
        line++;
      }
    }
    return line;
  }
}
