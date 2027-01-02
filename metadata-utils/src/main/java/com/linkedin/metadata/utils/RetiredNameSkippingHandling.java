package com.linkedin.metadata.utils;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.schema.validation.ValidationResult;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.SystemMetadata;
import java.net.URISyntaxException;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The installed handling, a test's override, or the strict default, as {@link
 * UnknownDataHandlings#handling} returns it: admitting data first skips a name the entity registry
 * retired, an entity type or an aspect of an entity type (see {@link RetiredNames}), whatever the
 * tolerance flags say. The cleanup step deletes a retired name's data, so indexing it, running
 * hooks on it or writing it again could bring that data back. The skip is counted and logged
 * through the caller's guard, like a skip of unknown data, and tagged as retired (see {@link
 * UnknownDataGuard#skippedRetired}).
 *
 * <p>The other methods that are given a name answer for a retired one as {@link TolerantHandling}
 * answers for a name the registry doesn't know, so readers skip its data until the cleanup step
 * deletes it: {@link #toleratesUnknown}, {@link #isUnknown}, {@link #isUnknownUrn}, {@link
 * #referencesUnknownEntityType}, {@link #entitySpecForData} and {@link #aspectSpecForData}. The
 * ones given an aspect do the same for its references to retired entity types: {@link
 * #stripUnknownReferences}, {@link #stripReporting}, {@link #mergeStoredReferences}, {@link
 * #aspectReferencesUnknownEntityType} and {@link #isFromNewerVersion}. A name that isn't retired,
 * and every other method, {@link #toleratesUnknownEntityAspect()} included, gets the wrapped
 * handling's answer.
 *
 * <p>A urn whose own entity type isn't retired, but whose key holds one that is (e.g. a schema
 * field of a retired entity type), is skipped by {@link #admitUrn} and {@link #admitEvent} as well,
 * and is unknown to {@link #isUnknownUrn}, whatever the tolerance flags say: it names a part of an
 * entity that is gone, so it reads as not found. The cleanup step deletes those records without
 * reading them through here.
 */
final class RetiredNameSkippingHandling implements UnknownDataHandling {

  @Nonnull private final UnknownDataHandling delegate;

  private RetiredNameSkippingHandling(@Nonnull final UnknownDataHandling delegate) {
    this.delegate = delegate;
  }

  /** {@code handling}, skipping retired names first. A wrapped handling is returned as it is. */
  @Nonnull
  static UnknownDataHandling wrap(@Nonnull final UnknownDataHandling handling) {
    return handling instanceof RetiredNameSkippingHandling
        ? handling
        : new RetiredNameSkippingHandling(handling);
  }

  /** The handling {@code handling} wraps, or {@code handling} itself when it isn't wrapped. */
  @Nonnull
  static UnknownDataHandling unwrap(@Nonnull final UnknownDataHandling handling) {
    return handling instanceof RetiredNameSkippingHandling wrapped ? wrapped.delegate : handling;
  }

  @Override
  public boolean admit(
      @Nonnull final UnknownDataGuard site,
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String entityType,
      @Nullable final String aspectName,
      @Nullable final Object subject) {
    return !skipsRetired(site, registry, metricUtils, entityType, aspectName, subject)
        && delegate.admit(site, registry, metricUtils, entityType, aspectName, subject);
  }

  @Override
  public boolean admitUrn(
      @Nonnull final UnknownDataGuard site,
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String urn,
      @Nullable final String aspectName) {
    final Urn parsed = parseUrn(registry, urn);
    return !skipsRetired(
            site,
            registry,
            metricUtils,
            parsed == null ? null : parsed.getEntityType(),
            aspectName,
            urn)
        && !skipsRetiredKey(site, registry, metricUtils, parsed)
        && delegate.admitUrn(site, registry, metricUtils, urn, aspectName);
  }

  /**
   * Checks the urn's entity type, then {@code entityType}, as a write of a proposal is checked,
   * then the entity types the urn's key holds.
   */
  @Override
  public boolean admitEvent(
      @Nonnull final UnknownDataGuard site,
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final Urn urn,
      @Nullable final String entityType,
      @Nullable final String aspectName) {
    final String urnEntityType = urn == null ? null : urn.getEntityType();
    return !skipsRetired(site, registry, metricUtils, urnEntityType, aspectName, urn)
        && (entityType == null
            || entityType.equalsIgnoreCase(urnEntityType)
            || !skipsRetired(site, registry, metricUtils, entityType, aspectName, urn))
        && !skipsRetiredKey(site, registry, metricUtils, urn)
        && delegate.admitEvent(site, registry, metricUtils, urn, entityType, aspectName);
  }

  @Override
  public boolean isUnknown(
      @Nonnull final EntityRegistry registry,
      @Nullable final String entityType,
      @Nullable final String aspectName) {
    return RetiredNameChecks.isRetired(registry, entityType, aspectName)
        ? RegistryKnowledge.isUnknown(registry, entityType, aspectName)
        : delegate.isUnknown(registry, entityType, aspectName);
  }

  @Override
  public boolean isUnknownUrn(
      @Nonnull final EntityRegistry registry,
      @Nullable final String urn,
      @Nullable final String aspectName) {
    final Urn parsed = parseUrn(registry, urn);
    if (RetiredNameChecks.isRetired(
        registry, parsed == null ? null : parsed.getEntityType(), aspectName)) {
      return RegistryKnowledge.classifyUrn(registry, urn, aspectName).isUnknown();
    }
    return (parsed != null && RetiredNameChecks.referencesRetiredEntityType(registry, parsed))
        || delegate.isUnknownUrn(registry, urn, aspectName);
  }

  @Override
  public boolean referencesUnknownEntityType(
      @Nonnull final EntityRegistry registry, @Nonnull final Urn urn) {
    return RetiredNameChecks.referencesRetiredEntityType(registry, urn)
        || delegate.referencesUnknownEntityType(registry, urn);
  }

  @Override
  public boolean isWrittenByNewerSchema(
      @Nullable final SystemMetadata systemMetadata, @Nullable final AspectSpec aspectSpec) {
    return delegate.isWrittenByNewerSchema(systemMetadata, aspectSpec);
  }

  @Nonnull
  @Override
  public Optional<EntitySpec> entitySpecForData(
      @Nonnull final EntityRegistry registry, @Nonnull final String entityType) {
    return RetiredNameChecks.isRetired(registry, entityType, null)
        ? registry.findEntitySpec(entityType)
        : delegate.entitySpecForData(registry, entityType);
  }

  @Nonnull
  @Override
  public Optional<AspectSpec> aspectSpecForData(
      @Nonnull final EntityRegistry registry,
      @Nonnull final String entityType,
      @Nonnull final String aspectName) {
    return RetiredNameChecks.isRetired(registry, entityType, aspectName)
        ? registry.findAspectSpec(entityType, aspectName)
        : delegate.aspectSpecForData(registry, entityType, aspectName);
  }

  @Override
  public int stripUnknownReferences(
      @Nonnull final RecordTemplate aspect, @Nonnull final EntityRegistry registry) {
    return readsRetiredReferences(registry)
        ? UnknownEntityUrnStripper.strip(aspect, registry, retiredEntityTypes(registry))
        : delegate.stripUnknownReferences(aspect, registry);
  }

  @Nonnull
  @Override
  public UnknownEntityUrnStripper.StripResult stripReporting(
      @Nonnull final RecordTemplate aspect, @Nonnull final EntityRegistry registry) {
    return readsRetiredReferences(registry)
        ? UnknownEntityUrnStripper.stripReporting(aspect, registry, retiredEntityTypes(registry))
        : delegate.stripReporting(aspect, registry);
  }

  /**
   * Parses the stored aspect whenever the registry retired an entity type, since only it shows the
   * references to that type a read dropped.
   */
  @Nonnull
  @Override
  public UnknownReferenceMerger.MergeResult mergeStoredReferences(
      @Nonnull final RecordTemplate request,
      @Nonnull final Supplier<RecordTemplate> stored,
      @Nonnull final EntityRegistry registry,
      final boolean removesRetiredReferences) {
    return readsRetiredReferences(registry)
        ? UnknownReferenceMerger.merge(
            request,
            stored.get(),
            registry,
            retiredEntityTypes(registry),
            RetiredNameChecks.removableEntityTypes(registry, removesRetiredReferences))
        : delegate.mergeStoredReferences(request, stored, registry, removesRetiredReferences);
  }

  @Override
  public int mergeStoredFields(
      @Nonnull final RecordTemplate request, @Nonnull final Supplier<RecordTemplate> stored) {
    return delegate.mergeStoredFields(request, stored);
  }

  @Override
  public boolean aspectReferencesUnknownEntityType(
      @Nonnull final RecordTemplate aspect, @Nonnull final EntityRegistry registry) {
    return delegate.aspectReferencesUnknownEntityType(aspect, registry)
        || referencesRetiredEntityType(aspect, registry);
  }

  @Override
  public boolean failsOnlyOnValuesFromNewerVersion(
      @Nullable final ValidationResult validationFailure) {
    return delegate.failsOnlyOnValuesFromNewerVersion(validationFailure);
  }

  @Override
  public boolean isFromNewerVersion(
      @Nullable final RecordTemplate aspect,
      @Nullable final SystemMetadata systemMetadata,
      @Nullable final AspectSpec aspectSpec,
      @Nonnull final EntityRegistry registry) {
    return delegate.isFromNewerVersion(aspect, systemMetadata, aspectSpec, registry)
        || (aspect != null && referencesRetiredEntityType(aspect, registry));
  }

  @Override
  public boolean toleratesUnknownEntityAspect() {
    return delegate.toleratesUnknownEntityAspect();
  }

  @Override
  public boolean toleratesUnknown(
      @Nonnull final EntityRegistry registry,
      @Nullable final String entityType,
      @Nullable final String aspectName) {
    return RetiredNameChecks.isRetired(registry, entityType, aspectName)
        || delegate.toleratesUnknown(registry, entityType, aspectName);
  }

  @Override
  public boolean toleratesUnknownEnum() {
    return delegate.toleratesUnknownEnum();
  }

  @Override
  public boolean toleratesUnknownData() {
    return delegate.toleratesUnknownData();
  }

  /** True, after reporting the skip, when the entity type or its aspect is retired. */
  private static boolean skipsRetired(
      @Nonnull final UnknownDataGuard site,
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final String entityType,
      @Nullable final String aspectName,
      @Nullable final Object subject) {
    if (entityType == null) {
      return false;
    }
    final RetiredNames retiredNames = RetiredNames.ofRegistry(registry);
    // Every admitted row and event comes through here, and most registries retire nothing.
    if (retiredNames.isEmpty()) {
      return false;
    }
    if (retiredNames.isRetired(entityType)) {
      site.skippedRetired(
          metricUtils, entityType, UnknownDataGuard.retiredEntityTypeReason(entityType), subject);
      return true;
    }
    if (aspectName != null && retiredNames.isRetired(entityType, aspectName)) {
      site.skippedRetired(
          metricUtils,
          entityType + "/" + aspectName,
          String.format(
              "aspect '%s' was retired from entity type '%s' in the entity registry",
              aspectName, entityType),
          subject);
      return true;
    }
    return false;
  }

  /**
   * Whether references to retired entity types are read here rather than by the wrapped handling:
   * when the registry retired one, unless the wrapped handling tolerates every entity type it
   * doesn't know, which includes the retired ones.
   */
  private boolean readsRetiredReferences(@Nonnull final EntityRegistry registry) {
    return !delegate.toleratesUnknownEntityAspect()
        && RetiredNameChecks.retiresEntityTypes(registry);
  }

  private boolean referencesRetiredEntityType(
      @Nonnull final RecordTemplate aspect, @Nonnull final EntityRegistry registry) {
    return readsRetiredReferences(registry)
        && UnknownEntityUrnStripper.referencesUnknownEntityType(
            aspect, registry, retiredEntityTypes(registry));
  }

  @Nonnull
  private static Predicate<String> retiredEntityTypes(@Nonnull final EntityRegistry registry) {
    return RetiredNames.ofRegistry(registry)::isRetired;
  }

  /**
   * The parsed urn, or null when it is null or can't be parsed. Also null when the registry retires
   * nothing, as there is no name to check it against: rows are read through here, and parsing each
   * urn would be wasted.
   */
  @Nullable
  private static Urn parseUrn(@Nonnull final EntityRegistry registry, @Nullable final String urn) {
    if (urn == null || RetiredNames.ofRegistry(registry).isEmpty()) {
      return null;
    }
    try {
      return Urn.createFromString(urn);
    } catch (URISyntaxException | IllegalArgumentException e) {
      return null;
    }
  }

  /**
   * True, after reporting the skip, when the urn's key holds a retired entity type. Called after
   * {@link #skipsRetired} has admitted the urn's own entity type.
   */
  private static boolean skipsRetiredKey(
      @Nonnull final UnknownDataGuard site,
      @Nonnull final EntityRegistry registry,
      @Nonnull final Optional<MetricUtils> metricUtils,
      @Nullable final Urn urn) {
    if (urn == null || !RetiredNameChecks.referencesRetiredEntityType(registry, urn)) {
      return false;
    }
    site.skippedRetired(
        metricUtils, urn.getEntityType() + "/key", UnknownDataGuard.RETIRED_KEY_REASON, urn);
    return true;
  }
}
