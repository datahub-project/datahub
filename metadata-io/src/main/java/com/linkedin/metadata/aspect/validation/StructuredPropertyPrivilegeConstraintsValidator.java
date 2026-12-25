package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.AssertionAuthorizationUtils;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

@Setter
@Getter
@Accessors(chain = true)
public class StructuredPropertyPrivilegeConstraintsValidator
    extends AbstractAspectAuthorizationValidator {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected List<AspectValidationException> validateItems(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull List<? extends BatchItem> items,
      @Nonnull Collection<? extends BatchItem> batchItems,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull AuthorizationSession session) {

    AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    List<AspectValidationException> failures = new ArrayList<>();

    Map<Urn, Aspect> currentAspects = fetchCurrentAspects(operationContext, items, aspectRetriever);
    Map<Urn, Boolean> entityExists = entityExists(operationContext, items, aspectRetriever);

    for (BatchItem item : items) {
      if (!STRUCTURED_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())) {
        continue;
      }
      // A missing answer is not "does not exist": that would classify the write as a create and
      // let Create Entity authorize a change to an entity that may already exist.
      if (existenceUnknown(item, entityExists)) {
        failures.add(
            AspectValidationException.forAuth(
                item, "Cannot authorize a structured property write without an existence result"));
        continue;
      }
      failures.addAll(
          validateStructuredProperties(
              operationContext,
              session,
              item,
              aspectRetriever,
              currentAspects.get(item.getUrn()),
              entityExists));
    }
    return failures;
  }

  @Nonnull
  private Map<Urn, Aspect> fetchCurrentAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull List<? extends BatchItem> items,
      @Nonnull AspectRetriever aspectRetriever) {
    Set<Urn> urns =
        items.stream()
            .filter(i -> STRUCTURED_PROPERTIES_ASPECT_NAME.equals(i.getAspectName()))
            .map(BatchItem::getUrn)
            .collect(Collectors.toSet());
    Map<Urn, Aspect> byUrn = new HashMap<>();
    if (urns.isEmpty()) {
      return byUrn;
    }
    AspectRetriever.getLatestAspectObjectsAcrossEntityTypes(
            aspectRetriever, operationContext, urns, Set.of(STRUCTURED_PROPERTIES_ASPECT_NAME))
        .forEach(
            (urn, aspectsByName) -> {
              Aspect aspect = aspectsByName.get(STRUCTURED_PROPERTIES_ASPECT_NAME);
              if (aspect != null) {
                byUrn.put(urn, aspect);
              }
            });
    return byUrn;
  }

  private List<AspectValidationException> validateStructuredProperties(
      @Nonnull OperationFingerprint operationContext,
      AuthorizationSession session,
      BatchItem item,
      AspectRetriever aspectRetriever,
      @Nullable Aspect currentAspect,
      @Nonnull Map<Urn, Boolean> entityExists) {
    StructuredProperties currentProps =
        currentAspect == null
            ? null
            : RecordUtils.toRecordTemplate(StructuredProperties.class, currentAspect.data());

    Set<Urn> difference;
    if (ChangeType.DELETE.equals(item.getChangeType())) {
      // The whole aspect is being removed, so every currently-assigned property is being
      // removed too - each one must be authorized, or a constrained user could bypass the
      // per-property removal check by deleting the aspect outright.
      difference =
          currentProps == null ? Collections.emptySet() : entriesByProperty(currentProps).keySet();
    } else {
      StructuredProperties newProps;
      newProps =
          PatchItemImpl.resolveProposedAspect(
              item, currentProps, aspectRetriever, StructuredProperties.class);

      if (newProps == null) {
        return Collections.emptyList();
      }
      difference = extractPropertyDifference(newProps, currentProps);
    }

    if (difference.isEmpty()) {
      return Collections.emptyList();
    }
    if (!AuthUtil.isAPIAuthorizedForStructuredPropertyModification(
            session,
            item.getUrn(),
            difference,
            operationFor(item.getUrn(), item.getChangeType(), entityExists))
        && !isAuthorizedViaAssertedEntities(
            operationContext, session, aspectRetriever, item.getUrn())) {
      return List.of(
          AspectValidationException.forAuth(
              item, "Unauthorized to modify one or more structured property Urns: " + difference));
    }
    return Collections.emptyList();
  }

  /**
   * An assertion's properties may also be set by an actor who manages the assertion through the
   * entities it asserts: Edit Entity Assertions or Edit Entity on every one of them, as for the
   * other assertion writes. This covers every property, whatever the property privilege's
   * sub-resource list. An assertion with no stored target has nothing to authorize against.
   */
  private static boolean isAuthorizedViaAssertedEntities(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull AuthorizationSession session,
      @Nonnull AspectRetriever aspectRetriever,
      @Nonnull Urn urn) {
    if (!AssertionAuthorizationUtils.isAssertionEntity(urn)) {
      return false;
    }
    // Stored targets decide, so a lagging replica must not hide them.
    OperationFingerprint primary =
        operationContext instanceof OperationContext opContext
            ? opContext.withReadPreference(ReadPreference.PRIMARY)
            : operationContext;
    AssertionInfo info =
        AssertionAuthorizationUtils.fetchAssertionInfos(primary, aspectRetriever, Set.of(urn))
            .get(urn);
    return AssertionAuthorizationUtils.isAuthorizedToEditAssertionsOnEntities(
        session,
        AssertionAuthorizationUtils.resolveAssertedEntityUrns(
            aspectRetriever.getEntityRegistry(), info));
  }

  /**
   * A property URN is "changed" if it was added, removed, its values differ, or the write sets what
   * an attribution source assigned to it and that differs.
   */
  private Set<Urn> extractPropertyDifference(
      @Nonnull StructuredProperties newProps, @Nullable StructuredProperties currentProps) {
    Map<Urn, StructuredPropertyValueAssignment> newEntries = entriesByProperty(newProps);
    Map<Urn, StructuredPropertyValueAssignment> currentEntries =
        currentProps == null ? Collections.emptyMap() : entriesByProperty(currentProps);

    Set<Urn> difference = new HashSet<>();
    newEntries.forEach(
        (urn, entry) -> {
          StructuredPropertyValueAssignment existing = currentEntries.get(urn);
          // PrimitivePropertyValueArray.equals() is order-sensitive, so re-sending the same
          // values in a different order is treated as a change. This only triggers an extra
          // authorization check (fail-restrictive), never a bypass.
          if (existing == null
              || !valuesOf(existing).equals(valuesOf(entry))
              // Names the writer, so it can assign the values that apply to another source.
              || !StructuredPropertyUtils.sameAttribution(
                  entry.getAttribution(), existing.getAttribution())
              || (entry.hasAllAttributedValues()
                  && !StructuredPropertyUtils.sameAttributedValues(
                      entry.getAllAttributedValues(),
                      StructuredPropertyUtils.getAllAttributedValues(existing)))) {
            difference.add(urn);
          }
        });
    currentEntries.keySet().stream()
        .filter(urn -> !newEntries.containsKey(urn))
        .forEach(difference::add);
    return difference;
  }

  private static PrimitivePropertyValueArray valuesOf(
      @Nonnull StructuredPropertyValueAssignment entry) {
    return Optional.ofNullable(entry.getValues()).orElse(new PrimitivePropertyValueArray());
  }

  private static Map<Urn, StructuredPropertyValueAssignment> entriesByProperty(
      @Nonnull StructuredProperties props) {
    return Optional.ofNullable(props.getProperties())
        .orElse(new StructuredPropertyValueAssignmentArray())
        .stream()
        .collect(
            Collectors.toMap(
                StructuredPropertyValueAssignment::getPropertyUrn, a -> a, (a, b) -> b));
  }

  @Nullable
  private static Map<Urn, Boolean> entityExists(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull List<? extends BatchItem> items,
      @Nonnull AspectRetriever aspectRetriever) {
    Set<Urn> urns =
        items.stream()
            .filter(
                item ->
                    AuthUtil.subResourceWriteOperationNeedsExistence(
                        item.getChangeType(), item.getUrn()))
            .map(BatchItem::getUrn)
            .collect(Collectors.toSet());
    if (urns.isEmpty()) {
      return Map.of();
    }
    return aspectRetriever.entityExists(operationContext, urns);
  }

  /**
   * True when the operation depends on existence and the lookup did not answer for this URN. An
   * explicit {@code false} is an answer; a null map, a missing key, or a null value is not.
   */
  private static boolean existenceUnknown(
      @Nonnull BatchItem item, @Nullable Map<Urn, Boolean> entityExists) {
    if (!AuthUtil.subResourceWriteOperationNeedsExistence(item.getChangeType(), item.getUrn())) {
      return false;
    }
    return entityExists == null || entityExists.get(item.getUrn()) == null;
  }

  private static ApiOperation operationFor(
      @Nonnull Urn urn, @Nonnull ChangeType changeType, @Nonnull Map<Urn, Boolean> entityExists) {
    return AuthUtil.subResourceWriteOperation(
        changeType, urn, Boolean.TRUE.equals(entityExists.get(urn)));
  }
}
