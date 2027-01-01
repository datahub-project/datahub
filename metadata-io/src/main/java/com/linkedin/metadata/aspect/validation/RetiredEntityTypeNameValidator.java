package com.linkedin.metadata.aspect.validation;

import com.datahub.context.OperationFingerprint;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceField;
import com.linkedin.metadata.utils.retired.ReferenceRule;
import com.linkedin.metadata.utils.retired.ReferenceValues;
import com.linkedin.metadata.utils.retired.RetiredReferenceValues;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Rejects a write that adds an entity type the registry retired, or a reference to one, to a field
 * of the {@link ReferenceCatalog}: a field that names entity types, or one that holds urns as plain
 * strings. Urn-typed fields are left to {@link RetiredEntityReferenceValidator}, except for entity
 * type urns ({@code urn:li:entityType:datahub.<type>}), which that validator doesn't treat as
 * references. Each field is compared at pre-commit with the same field of the stored aspect, so a
 * patch is checked as applied, and a name the field already holds can be kept or removed.
 *
 * <p>A value counts when it is:
 *
 * <ul>
 *   <li>an entity type urn of a retired type, in any catalog field;
 *   <li>a urn of a retired type, a urn nesting one in its key, or a urn prefix of a retired type
 *       ({@code urn:li:<type>:}, as policies match urns by), in a plain string field;
 *   <li>the name of a retired type, in a type-name field. In a filter criterion's {@code values},
 *       only when the criterion's field names entity types.
 * </ul>
 *
 * <p>Fields the catalog marks {@link ReferenceRule#NOT_A_REFERENCE} are skipped. Text that encodes
 * references, such as a metadata test's JSON, isn't parsed. Nothing is done while the registry
 * retired no entity type.
 */
@Setter
@Getter
@Accessors(chain = true)
public class RetiredEntityTypeNameValidator extends AspectPayloadValidator {
  @Nonnull private AspectPluginConfig config;

  @Nullable private volatile Catalog catalog;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    final EntityRegistry registry = retrieverContext.getAspectRetriever().getEntityRegistry();
    final RetiredNames retiredNames = registry.getRetiredNames();
    if (changeMCPs.isEmpty() || retiredNames.getEntities().isEmpty()) {
      return Stream.empty();
    }
    final Catalog fields = catalog(registry, changeMCPs);
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (ChangeMCP item : changeMCPs) {
      final List<Check> checks = fields.checks(item.getAspectName());
      if (checks.isEmpty()) {
        continue;
      }
      final Map<String, Set<String>> written =
          found(checks, item.getRecordTemplate(), registry, retiredNames);
      if (written.isEmpty()) {
        continue;
      }
      final Map<String, Set<String>> stored =
          found(checks, item.getPreviousRecordTemplate(), registry, retiredNames);
      written.forEach(
          (field, names) -> {
            final Set<String> added = new TreeSet<>(names);
            added.removeAll(stored.getOrDefault(field, Set.of()));
            if (!added.isEmpty()) {
              exceptions.addException(
                  item,
                  String.format(
                      "Field %s of %s adds retired entity types or references to them: %s. A"
                          + " write can keep or remove what the stored aspect holds, not add to"
                          + " it.",
                      field, item.getAspectName(), added));
            }
          });
    }
    return exceptions.streamAllExceptions();
  }

  /**
   * The catalog for the registry, built on first use and rebuilt when the registry, or the spec of
   * an aspect being written, changed since: a plugin registry merged in later changes the registry
   * in place.
   */
  @Nonnull
  private Catalog catalog(
      @Nonnull final EntityRegistry registry, @Nonnull final Collection<ChangeMCP> changeMCPs) {
    final Catalog current = catalog;
    if (current != null && current.covers(registry, changeMCPs)) {
      return current;
    }
    final Catalog built =
        new Catalog(
            registry, new HashMap<>(registry.getAspectSpecs()), ReferenceCatalog.load(registry));
    catalog = built;
    return built;
  }

  /**
   * The retired types and references an aspect holds, by field path. Type names are kept in lower
   * case without the {@code datahub.} prefix of an entity type urn, so differently spelled names of
   * one type match.
   */
  @Nonnull
  private static Map<String, Set<String>> found(
      @Nonnull final List<Check> checks,
      @Nullable final RecordTemplate aspect,
      @Nonnull final EntityRegistry registry,
      @Nonnull final RetiredNames retiredNames) {
    if (aspect == null) {
      return Map.of();
    }
    final Map<String, Set<String>> byField = new HashMap<>();
    for (Check check : checks) {
      for (ReferenceValues.Value value :
          ReferenceValues.read(aspect.data(), check.field().path())) {
        final String reference = reference(check, value, registry, retiredNames);
        if (reference != null) {
          byField.computeIfAbsent(value.path(), key -> new HashSet<>()).add(reference);
        }
      }
    }
    return byField;
  }

  /**
   * The retired type or reference the value is, or null. A urn-typed field is left to the urn
   * check, except for an entity type urn, which names a type.
   */
  @Nullable
  private static String reference(
      @Nonnull final Check check,
      @Nonnull final ReferenceValues.Value value,
      @Nonnull final EntityRegistry registry,
      @Nonnull final RetiredNames retiredNames) {
    if (check.urnTyped() && !RetiredReferenceValues.isEntityTypeUrn(value)) {
      return null;
    }
    return RetiredReferenceValues.retiredReference(check.field(), value, registry, retiredNames);
  }

  /** A catalog field to check, and whether its schema types it as a urn. */
  private record Check(@Nonnull ReferenceField field, boolean urnTyped) {}

  /**
   * The catalog of one registry, with each aspect's checks worked out on first use. {@code specs}
   * are the registry's aspect specs when the catalog was built.
   */
  private record Catalog(
      @Nonnull EntityRegistry registry,
      @Nonnull Map<String, AspectSpec> specs,
      @Nonnull ReferenceCatalog references,
      @Nonnull Map<String, List<Check>> byAspect) {

    private Catalog(
        @Nonnull EntityRegistry registry,
        @Nonnull Map<String, AspectSpec> specs,
        @Nonnull ReferenceCatalog references) {
      this(registry, specs, references, new ConcurrentHashMap<>());
    }

    /** Whether the catalog is of the registry, with the specs it now has for these aspects. */
    private boolean covers(
        @Nonnull final EntityRegistry current, @Nonnull final Collection<ChangeMCP> changeMCPs) {
      if (current != registry) {
        return false;
      }
      final Map<String, AspectSpec> currentSpecs = current.getAspectSpecs();
      return changeMCPs.stream()
          .map(ChangeMCP::getAspectName)
          .allMatch(name -> currentSpecs.get(name) == specs.get(name));
    }

    @Nonnull
    private List<Check> checks(@Nonnull final String aspectName) {
      return byAspect.computeIfAbsent(aspectName, this::build);
    }

    @Nonnull
    private List<Check> build(@Nonnull final String aspectName) {
      final AspectSpec aspectSpec = registry.getAspectSpecs().get(aspectName);
      return references.fieldsOf(aspectName).stream()
          .filter(field -> field.rule() != ReferenceRule.NOT_A_REFERENCE)
          .map(
              field ->
                  new Check(
                      field,
                      aspectSpec != null
                          && ReferenceValues.isUrnTyped(
                              aspectSpec.getPegasusSchema(), field.path())))
          .toList();
    }
  }
}
