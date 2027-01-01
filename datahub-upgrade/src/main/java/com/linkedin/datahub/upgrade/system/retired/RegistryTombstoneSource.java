package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * The tombstones of the entity registry the run's context carries: every retired entity type,
 * sorted by name, then every retired aspect, sorted by {@code <entity type>.<aspect>}. Each one
 * lists the registry files that retire it ({@link RetiredNames#getEntityOrigins}, {@link
 * RetiredNames#getAspectOrigins}).
 *
 * <p>An aspect of a retired entity type is left out: the entity type's tombstone deletes all of the
 * type's data, its aspects included. Each one left out is logged once.
 */
@Slf4j
public class RegistryTombstoneSource implements RetiredTombstoneSource {

  private final Set<String> loggedAspectsOfRetiredTypes = ConcurrentHashMap.newKeySet();

  @Nonnull
  @Override
  public List<RetiredTombstone> tombstones(@Nonnull final OperationContext opContext) {
    final RetiredNames names = RetiredNames.ofRegistry(opContext.getEntityRegistry());
    final List<RetiredTombstone> tombstones = new ArrayList<>();
    names.getEntities().stream()
        .sorted(Comparator.comparing(RetiredEntity::getName))
        .map(
            entity ->
                RetiredTombstone.ofEntityType(entity.getName(), entity.isCascade())
                    .withOrigins(origins(names.getEntityOrigins(entity.getName()))))
        .forEach(tombstones::add);
    names.getAspects().stream()
        .sorted(Comparator.comparing(RegistryTombstoneSource::aspectKey))
        .filter(aspect -> !ofRetiredEntityType(names, aspect))
        .map(
            aspect ->
                RetiredTombstone.ofAspect(
                        aspect.getEntity(),
                        aspect.getName(),
                        aspect.getSearchFields(),
                        aspect.getRelationships())
                    .withOrigins(
                        origins(names.getAspectOrigins(aspect.getEntity(), aspect.getName()))))
        .forEach(tombstones::add);
    return tombstones;
  }

  private boolean ofRetiredEntityType(
      @Nonnull final RetiredNames names, @Nonnull final RetiredAspect aspect) {
    if (!names.isRetired(aspect.getEntity())) {
      return false;
    }
    if (loggedAspectsOfRetiredTypes.add(aspectKey(aspect))) {
      log.info(
          "Retired aspect {} belongs to retired entity type {}, whose tombstone deletes all of its"
              + " data; leaving the aspect's own tombstone out",
          aspectKey(aspect),
          aspect.getEntity());
    }
    return true;
  }

  @Nonnull
  private static List<String> origins(@Nonnull final List<TombstoneOrigin> origins) {
    return origins.stream().map(TombstoneOrigin::toString).toList();
  }

  @Nonnull
  private static String aspectKey(@Nonnull final RetiredAspect aspect) {
    return aspect.getEntity() + "." + aspect.getName();
  }
}
