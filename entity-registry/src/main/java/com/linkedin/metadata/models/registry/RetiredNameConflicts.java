package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Checks a registry source's names and tombstones against itself and the sources the registry was
 * built from so far. Each pair is checked in both directions, so the outcome doesn't depend on the
 * order plugins load in; only which source a message names can change.
 */
final class RetiredNameConflicts {

  private RetiredNameConflicts() {}

  /**
   * @throws RetiredNameConflictException if the source registers a name it or an earlier source
   *     retires, retires a name an earlier source registers or a protected name, or, as a plugin,
   *     retires a name core retires (or the other way round)
   */
  static void check(
      @Nonnull final RegistryNames source, @Nonnull final List<RegistryNames> builtSoFar)
      throws RetiredNameConflictException {
    final Set<String> conflicts = new LinkedHashSet<>();
    checkProtected(source, builtSoFar, conflicts);
    checkOwnFile(source, conflicts);
    for (final RegistryNames existing : builtSoFar) {
      checkRegistersRetired(source, existing, conflicts);
      checkRetiresRegistered(source, existing, conflicts);
      checkCoreTombstones(source, existing, conflicts);
    }
    if (!conflicts.isEmpty()) {
      throw new RetiredNameConflictException(new ArrayList<>(conflicts));
    }
  }

  private static void checkProtected(
      @Nonnull final RegistryNames source,
      @Nonnull final List<RegistryNames> builtSoFar,
      @Nonnull final Set<String> conflicts) {
    for (final RetiredEntity entity : source.getRetired().getEntities()) {
      if (ProtectedNames.isProtectedEntityType(entity.getName())) {
        conflicts.add(
            String.format(
                "%s retires entity type '%s', which is protected and can't be retired.",
                subject(source), entity.getName()));
      }
    }
    for (final RetiredAspect aspect : source.getRetired().getAspects()) {
      final String keyAspect = keyAspectOf(aspect.getEntity(), source, builtSoFar);
      if (aspect.getName().equalsIgnoreCase(keyAspect)) {
        conflicts.add(
            String.format(
                "%s retires aspect '%s' of entity type '%s', which is its key aspect: retire the"
                    + " entity type instead.",
                subject(source), aspect.getName(), aspect.getEntity()));
      } else if (ProtectedNames.isProtectedAspect(aspect.getName(), keyAspect)) {
        conflicts.add(
            String.format(
                "%s retires aspect '%s' of entity type '%s', which is protected and can't be"
                    + " retired.",
                subject(source), aspect.getName(), aspect.getEntity()));
      }
    }
  }

  private static void checkOwnFile(
      @Nonnull final RegistryNames source, @Nonnull final Set<String> conflicts) {
    for (final RetiredEntity entity : source.getRetired().getEntities()) {
      if (source.registers(entity.getName())) {
        conflicts.add(
            String.format(
                "%s both registers and retires entity type '%s'.",
                subject(source), entity.getName()));
      }
    }
    for (final RetiredAspect aspect : source.getRetired().getAspects()) {
      if (source.attaches(aspect.getEntity(), aspect.getName())) {
        conflicts.add(
            String.format(
                "%s both attaches aspect '%s' to entity type '%s' and retires it.",
                subject(source), aspect.getName(), aspect.getEntity()));
      }
    }
  }

  private static void checkRegistersRetired(
      @Nonnull final RegistryNames source,
      @Nonnull final RegistryNames existing,
      @Nonnull final Set<String> conflicts) {
    for (final RetiredEntity entity : existing.getRetired().getEntities()) {
      if (source.registers(entity.getName())) {
        conflicts.add(
            String.format(
                "%s registers entity type '%s', which %s has retired.",
                subject(source), entity.getName(), existing.describeFor(source)));
      }
    }
    for (final RetiredAspect aspect : existing.getRetired().getAspects()) {
      if (source.attaches(aspect.getEntity(), aspect.getName())) {
        conflicts.add(
            String.format(
                "%s attaches aspect '%s' to entity type '%s', which %s has retired from it.",
                subject(source),
                aspect.getName(),
                aspect.getEntity(),
                existing.describeFor(source)));
      }
    }
  }

  private static void checkRetiresRegistered(
      @Nonnull final RegistryNames source,
      @Nonnull final RegistryNames existing,
      @Nonnull final Set<String> conflicts) {
    for (final RetiredEntity entity : source.getRetired().getEntities()) {
      if (existing.registers(entity.getName())) {
        conflicts.add(
            String.format(
                "%s retires entity type '%s', which %s still registers.",
                subject(source), entity.getName(), existing.describeFor(source)));
      }
    }
    for (final RetiredAspect aspect : source.getRetired().getAspects()) {
      if (existing.attaches(aspect.getEntity(), aspect.getName())) {
        conflicts.add(
            String.format(
                "%s retires aspect '%s' of entity type '%s', which %s still attaches to it.",
                subject(source),
                aspect.getName(),
                aspect.getEntity(),
                existing.describeFor(source)));
      }
    }
  }

  /** Only core can retire a core name, so a plugin's tombstone may not repeat one of core's. */
  private static void checkCoreTombstones(
      @Nonnull final RegistryNames source,
      @Nonnull final RegistryNames existing,
      @Nonnull final Set<String> conflicts) {
    if (source.isCore() == existing.isCore()) {
      return;
    }
    final RegistryNames plugin = source.isCore() ? existing : source;
    final RetiredNames core = source.isCore() ? source.getRetired() : existing.getRetired();
    for (final RetiredEntity entity : plugin.getRetired().getEntities()) {
      if (core.isRetired(entity.getName())) {
        conflicts.add(
            String.format(
                "%s retires entity type '%s', which core retires. Remove the tombstone from the"
                    + " plugin.",
                subject(plugin), entity.getName()));
      }
    }
    for (final RetiredAspect aspect : plugin.getRetired().getAspects()) {
      if (core.isRetired(aspect.getEntity(), aspect.getName())) {
        conflicts.add(
            String.format(
                "%s retires aspect '%s' of entity type '%s', which core retires. Remove the"
                    + " tombstone from the plugin.",
                subject(plugin), aspect.getName(), aspect.getEntity()));
      }
    }
  }

  /** The key aspect from the source itself, else from the first earlier source that names one. */
  @Nullable
  private static String keyAspectOf(
      @Nonnull final String entityType,
      @Nonnull final RegistryNames source,
      @Nonnull final List<RegistryNames> builtSoFar) {
    final String own = source.keyAspectOf(entityType);
    if (own != null) {
      return own;
    }
    return builtSoFar.stream()
        .map(names -> names.keyAspectOf(entityType))
        .filter(Objects::nonNull)
        .findFirst()
        .orElse(null);
  }

  @Nonnull
  private static String subject(@Nonnull final RegistryNames source) {
    final String described = source.describe();
    return Character.toUpperCase(described.charAt(0)) + described.substring(1);
  }
}
