package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.CONTAINER_ENTITY_NAME;
import static com.linkedin.metadata.Constants.CORP_GROUP_ENTITY_NAME;
import static com.linkedin.metadata.Constants.CORP_USER_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_INSTANCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DOMAIN_ENTITY_NAME;
import static com.linkedin.metadata.Constants.GLOSSARY_NODE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.GLOSSARY_TERM_ENTITY_NAME;
import static com.linkedin.metadata.Constants.TAG_ENTITY_NAME;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.authorization.EntityFieldType;
import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.UrnValidationUtil;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchFilter;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Validator to ensure that policy filter field types and privilege constraint field types are valid
 * EntityFieldType enum values, and that the values of fields that hold URNs are URNs of an entity
 * type the field can match.
 *
 * <p>Only URN values the stored policy does not already have are rejected, so a policy saved before
 * this check can still be edited or deactivated.
 */
@Slf4j
@Setter
@Getter
@Accessors(chain = true)
public class PolicyFieldTypeValidator extends AspectPayloadValidator {
  @Nonnull private AspectPluginConfig config;

  private static final Set<String> VALID_ENTITY_FIELD_TYPES =
      Arrays.stream(EntityFieldType.values())
          .map(EntityFieldType::name)
          .collect(Collectors.toSet());

  /** Entity types each URN-valued field can match. An empty list allows any registered type. */
  private static final Map<EntityFieldType, List<String>> URN_FIELD_ENTITY_TYPES =
      new EnumMap<>(
          Map.of(
              EntityFieldType.URN, List.of(),
              EntityFieldType.RESOURCE_URN, List.of(),
              EntityFieldType.DOMAIN, List.of(DOMAIN_ENTITY_NAME),
              EntityFieldType.CONTAINER, List.of(CONTAINER_ENTITY_NAME),
              EntityFieldType.TAG, List.of(TAG_ENTITY_NAME),
              EntityFieldType.GLOSSARY,
                  List.of(GLOSSARY_TERM_ENTITY_NAME, GLOSSARY_NODE_ENTITY_NAME),
              EntityFieldType.OWNER, List.of(CORP_USER_ENTITY_NAME, CORP_GROUP_ENTITY_NAME),
              EntityFieldType.GROUP_MEMBERSHIP, List.of(CORP_GROUP_ENTITY_NAME),
              EntityFieldType.DATA_PLATFORM_INSTANCE, List.of(DATA_PLATFORM_INSTANCE_ENTITY_NAME)));

  /** Whether to check URN values. Field types are checked either way. */
  private boolean validateFilterUrns = true;

  /** A URN value a field cannot match, in the resource filter or the privilege constraints. */
  private record InvalidFilterUrn(
      boolean privilegeConstraints, EntityFieldType field, String value) {}

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {

    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    // Field types are defined in code, so a newer version adding one doesn't bump the schema
    // version; any stored value at the same criteria field counts.
    final StoredAspectValues stored = StoredAspectValues.any(operationContext, retrieverContext);

    mcpItems.forEach(
        item -> {
          if (ChangeType.PATCH.equals(item.getChangeType()) && item instanceof MCPItem) {
            validatePatchItem(
                (MCPItem) item, exceptions, stored, operationContext, retrieverContext);
            return;
          }
          DataHubPolicyInfo policyInfo = item.getAspect(DataHubPolicyInfo.class);
          validatePolicyInfo(item, policyInfo, exceptions, stored);
          validateProposedUrns(item, policyInfo, exceptions, operationContext, retrieverContext);
        });

    return exceptions.streamAllExceptions();
  }

  /**
   * A patch item carries only its delta; rebuild a partial policy from each add/replace operation
   * (e.g. a value at {@code /resources/filter} becomes {@code {"resources":{"filter":<value>}}})
   * and validate the field types and URN values it contains. Unparseable values are left to schema
   * validation at merge time.
   */
  private void validatePatchItem(
      MCPItem item,
      ValidationExceptionCollection exceptions,
      StoredAspectValues stored,
      OperationFingerprint operationContext,
      RetrieverContext retrieverContext) {
    PatchOperationUtils.addAndReplaceValues(item)
        .forEach(
            op ->
                PatchOperationUtils.nestValueAtObjectPath(op.getFirst(), op.getSecond())
                    .ifPresent(
                        nested -> {
                          try {
                            DataHubPolicyInfo delta =
                                RecordUtils.toRecordTemplate(
                                    DataHubPolicyInfo.class, nested.toString());
                            validatePolicyInfo(item, delta, exceptions, stored);
                            validateProposedUrns(
                                item, delta, exceptions, operationContext, retrieverContext);
                          } catch (RuntimeException e) {
                            // unparseable delta — schema validation rejects it at merge time
                          }
                        }));
  }

  private void validatePolicyInfo(
      BatchItem item,
      DataHubPolicyInfo policyInfo,
      ValidationExceptionCollection exceptions,
      StoredAspectValues stored) {
    if (policyInfo != null && policyInfo.hasResources()) {
      if (policyInfo.getResources().hasFilter()) {
        validateFilter(
            item, policyInfo.getResources().getFilter(), "/resources/filter", exceptions, stored);
      }
      if (policyInfo.getResources().hasPrivilegeConstraints()) {
        validateFilter(
            item,
            policyInfo.getResources().getPrivilegeConstraints(),
            "/resources/privilegeConstraints",
            exceptions,
            stored);
      }
    }
  }

  private void validateFilter(
      BatchItem item,
      PolicyMatchFilter filter,
      @Nonnull final String filterPath,
      ValidationExceptionCollection exceptions,
      StoredAspectValues stored) {
    if (filter != null && filter.hasCriteria()) {
      for (PolicyMatchCriterion criterion : filter.getCriteria()) {
        String field = criterion.getField();
        // A field type a newer version added (read after a rollback) that the policy already
        // stores is kept on re-save; only newly added unknown field types are rejected.
        if (!VALID_ENTITY_FIELD_TYPES.contains(field)
            && !stored.contains(item, filterPath + "/criteria/*/field", field)) {
          exceptions.addException(
              AspectValidationException.forItem(item, invalidFieldTypeMessage(field)));
        }
      }
    }
  }

  /** Reports invalid URN values, reading the stored policy only when there are some. */
  private void validateProposedUrns(
      BatchItem item,
      @Nullable DataHubPolicyInfo proposed,
      ValidationExceptionCollection exceptions,
      OperationFingerprint operationContext,
      RetrieverContext retrieverContext) {
    EntityRegistry entityRegistry = retrieverContext.getAspectRetriever().getEntityRegistry();
    Map<InvalidFilterUrn, String> invalid = invalidFilterUrns(proposed, entityRegistry);
    if (invalid.isEmpty()) {
      return;
    }
    SystemAspect stored =
        retrieverContext
            .getAspectRetriever()
            .getLatestSystemAspect(operationContext, item.getUrn(), item.getAspectName());
    DataHubPolicyInfo storedInfo =
        stored == null || stored.getRecordTemplate() == null
            ? null
            : new DataHubPolicyInfo(stored.getRecordTemplate().data());
    reportIntroducedUrns(item, invalid, storedInfo, entityRegistry, exceptions);
  }

  private void reportIntroducedUrns(
      BatchItem item,
      Map<InvalidFilterUrn, String> invalid,
      @Nullable DataHubPolicyInfo before,
      EntityRegistry entityRegistry,
      ValidationExceptionCollection exceptions) {
    if (invalid.isEmpty()) {
      return;
    }
    Set<InvalidFilterUrn> alreadyStored = invalidFilterUrns(before, entityRegistry).keySet();
    // The policy editor converts the deprecated resources list into a URN filter criterion.
    Set<String> legacyResources =
        before != null && before.hasResources() && before.getResources().hasResources()
            ? Set.copyOf(before.getResources().getResources())
            : Set.of();
    invalid.forEach(
        (urn, message) -> {
          boolean fromLegacyResources =
              !urn.privilegeConstraints()
                  && urn.field() == EntityFieldType.URN
                  && legacyResources.contains(urn.value());
          if (!alreadyStored.contains(urn) && !fromLegacyResources) {
            exceptions.addException(item, message);
          }
        });
  }

  /** The policy's invalid URN values, each with its error message. Empty when the check is off. */
  private Map<InvalidFilterUrn, String> invalidFilterUrns(
      @Nullable DataHubPolicyInfo policyInfo, EntityRegistry entityRegistry) {
    Map<InvalidFilterUrn, String> invalid = new HashMap<>();
    if (validateFilterUrns) {
      collectInvalidUrns(policyInfo, false, entityRegistry, invalid);
      collectInvalidUrns(policyInfo, true, entityRegistry, invalid);
    }
    return invalid;
  }

  private static void collectInvalidUrns(
      @Nullable DataHubPolicyInfo policyInfo,
      boolean privilegeConstraints,
      EntityRegistry entityRegistry,
      Map<InvalidFilterUrn, String> invalid) {
    PolicyMatchFilter filter = filter(policyInfo, privilegeConstraints);
    if (filter == null || !filter.hasCriteria()) {
      return;
    }
    String path =
        (privilegeConstraints ? "/resources/privilegeConstraints" : "/resources/filter")
            + "/criteria/*/values";
    for (PolicyMatchCriterion criterion : filter.getCriteria()) {
      // STARTS_WITH values are prefixes, which need not be complete URNs.
      if (!criterion.hasField()
          || !criterion.hasValues()
          || PolicyMatchCondition.STARTS_WITH.equals(criterion.getCondition())) {
        continue;
      }
      String normalizedField = criterion.getField().toUpperCase(Locale.ROOT);
      if (!VALID_ENTITY_FIELD_TYPES.contains(normalizedField)) {
        continue;
      }
      EntityFieldType field = EntityFieldType.valueOf(normalizedField);
      List<String> entityTypes = URN_FIELD_ENTITY_TYPES.get(field);
      if (entityTypes == null) {
        continue;
      }
      // The policy editor renames the deprecated RESOURCE_URN to URN, so they count as one field.
      EntityFieldType comparedField =
          field == EntityFieldType.RESOURCE_URN ? EntityFieldType.URN : field;
      for (String value : criterion.getValues()) {
        String error = urnError(path, value, entityTypes, entityRegistry);
        if (error != null) {
          invalid.put(
              new InvalidFilterUrn(privilegeConstraints, comparedField, value),
              String.format("Invalid value for policy field %s. %s", field, error));
        }
      }
    }
  }

  @Nullable
  private static String urnError(
      String path, String value, List<String> entityTypes, EntityRegistry entityRegistry) {
    final Urn urn;
    try {
      urn = UrnUtils.requireUrn(value);
    } catch (IllegalArgumentException e) {
      return UrnAnnotationValidator.formatInvalidUrnMessage(path, value, entityTypes);
    }
    if (!entityTypes.isEmpty() && !entityTypes.contains(urn.getEntityType())) {
      return UrnAnnotationValidator.formatEntityTypeMismatchMessage(path, urn, entityTypes);
    }
    try {
      // Not strict: existing entities can have legacy characters that strict mode rejects.
      UrnValidationUtil.validateUrn(entityRegistry, urn, false);
    } catch (RuntimeException e) {
      return String.format("Invalid URN at path %s: %s", path, e.getMessage());
    }
    return null;
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    // Index-addressed and append ops on a criteria array (e.g. /resources/filter/criteria/0 or
    // /criteria/-) cannot be rebuilt as a partial policy at the request stage, so the patched
    // policy is checked here. Only field types and URN values the stored policy did not already
    // have at the same filter are reported: stored data must not block unrelated patches.
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    EntityRegistry entityRegistry = retrieverContext.getAspectRetriever().getEntityRegistry();
    changeMCPs.stream()
        .filter(PatchOperationUtils::isAppliedPatch)
        .forEach(
            item -> {
              DataHubPolicyInfo before = item.getPreviousAspect(DataHubPolicyInfo.class);
              DataHubPolicyInfo after = item.getAspect(DataHubPolicyInfo.class);
              reportIntroducedFieldTypes(
                  item, filter(after, false), filter(before, false), exceptions);
              reportIntroducedFieldTypes(
                  item, filter(after, true), filter(before, true), exceptions);
              reportIntroducedUrns(
                  item,
                  invalidFilterUrns(after, entityRegistry),
                  before,
                  entityRegistry,
                  exceptions);
            });
    return exceptions.streamAllExceptions();
  }

  @Nullable
  private static PolicyMatchFilter filter(
      @Nullable DataHubPolicyInfo policyInfo, boolean privilegeConstraints) {
    if (policyInfo == null || !policyInfo.hasResources()) {
      return null;
    }
    return privilegeConstraints
        ? policyInfo.getResources().getPrivilegeConstraints()
        : policyInfo.getResources().getFilter();
  }

  private static Set<String> criteriaFields(@Nullable PolicyMatchFilter filter) {
    if (filter == null || !filter.hasCriteria()) {
      return Set.of();
    }
    return filter.getCriteria().stream()
        .map(PolicyMatchCriterion::getField)
        .collect(Collectors.toSet());
  }

  private static void reportIntroducedFieldTypes(
      ChangeMCP item,
      @Nullable PolicyMatchFilter after,
      @Nullable PolicyMatchFilter before,
      ValidationExceptionCollection exceptions) {
    // Stored unknown field types are kept only while unknown enums are tolerated, as at the request
    // stage (StoredAspectValues.any).
    Set<String> stored = handling().toleratesUnknownEnum() ? criteriaFields(before) : Set.of();
    criteriaFields(after).stream()
        .filter(field -> !VALID_ENTITY_FIELD_TYPES.contains(field) && !stored.contains(field))
        .forEach(field -> exceptions.addException(item, invalidFieldTypeMessage(field)));
  }

  private static String invalidFieldTypeMessage(String field) {
    return String.format(
        "Invalid field type '%s'. Must be one of: %s",
        field, String.join(", ", VALID_ENTITY_FIELD_TYPES));
  }
}
