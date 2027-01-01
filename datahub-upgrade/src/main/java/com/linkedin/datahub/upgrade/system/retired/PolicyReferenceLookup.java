package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATAHUB_POLICY_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.POLICY_ENTITY_NAME;

import com.datahub.authorization.EntityFieldType;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.utils.retired.ReferenceFix;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchFilter;
import com.linkedin.policy.StructuredPropertyCriterionValue;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Finds the policies that name a retired entity type. A policy that names it decides what someone
 * may do to assets of the type, and removing the name can widen what the policy grants: a resource
 * filter left without criteria applies to every asset, an empty privilege constraint lets the
 * privilege apply to every sub-resource, and a {@code NOT_EQUALS} criterion with a value removed
 * matches more. So the cleanup never edits a policy; an admin changes or deletes it, and the next
 * run carries on.
 *
 * <p>It reads every stored policy from primary storage, active, inactive or soft-deleted, since a
 * policy can be turned on or restored later. Search isn't used: it leaves soft-deleted policies out
 * and can lag behind a recent edit.
 *
 * <p>In the resource filter and the privilege constraints, a criterion names the type, whatever its
 * condition, {@code NOT_EQUALS} included, when:
 *
 * <ul>
 *   <li>its field is {@code TYPE} or the older {@code RESOURCE_TYPE}, in any case, as {@code
 *       PolicyEngine} reads it, and a value is the type's name in any case; or
 *   <li>a value, or a structured property urn or value, is a urn of the type: {@code
 *       urn:li:<type>:...}, also nested in another urn's key. This covers {@code URN} and the older
 *       {@code RESOURCE_URN}, and any other field whose values are urns.
 * </ul>
 *
 * <p>The older {@code resources.type} and {@code resources.resources} fields name it the same way.
 * They are read even when the policy also has a filter, which {@code PolicyEngine} then uses
 * instead, because removing the filter would bring them back into use.
 *
 * <p>Each place in a policy that names the type is one reference, sampled as the policy urn and the
 * place, such as {@code resources.filter.criteria[0]: TYPE NOT_EQUALS oldThing}. A policy that
 * can't be read counts as failed.
 */
public class PolicyReferenceLookup extends StoredFilterReferenceLookup<DataHubPolicyInfo>
    implements AdminDeletesInUi {

  static final String ID = "policies";

  private static final String FILTER = "resources.filter";
  private static final String PRIVILEGE_CONSTRAINTS = "resources.privilegeConstraints";
  private static final String LEGACY_TYPE = "resources.type";
  private static final String LEGACY_RESOURCES = "resources.resources";

  public PolicyReferenceLookup(@Nonnull final AspectDao aspectDao) {
    super(aspectDao, POLICY_ENTITY_NAME, DATAHUB_POLICY_INFO_ASPECT_NAME, DataHubPolicyInfo.class);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "policies: resource filters, privilege constraints and the older resource fields";
  }

  /**
   * No: a policy criterion's field is a kind of resource field, such as {@code TAG}, which the
   * policy engine reads from aspects, not a search field.
   */
  @Override
  public boolean looksUpAspects() {
    return false;
  }

  /** Each place in {@code policy} that names the target's entity type, described for the record. */
  @Nonnull
  @Override
  List<String> placesNaming(
      @Nonnull final DataHubPolicyInfo policy, @Nonnull final StoredFilterMatching.Target target) {
    final List<String> places = new ArrayList<>();
    // The check doesn't look up an aspect tombstone here: a policy names no search fields.
    if (target.tombstone().isAspect() || !policy.hasResources()) {
      return places;
    }
    final String entityType = target.tombstone().entityType();
    final DataHubResourceFilter resources = policy.getResources();
    if (resources.hasFilter()) {
      addCriteria(places, FILTER, resources.getFilter(), entityType);
    }
    if (resources.hasPrivilegeConstraints()) {
      addCriteria(places, PRIVILEGE_CONSTRAINTS, resources.getPrivilegeConstraints(), entityType);
    }
    if (resources.hasType() && isTypeName(resources.getType(), entityType)) {
      places.add(LEGACY_TYPE + ": " + resources.getType());
    }
    if (resources.hasResources()) {
      StoredFilterMatching.addPlace(
          places,
          LEGACY_RESOURCES,
          resources.getResources().stream()
              .filter(value -> StoredFilterMatching.holdsUrnOf(value, entityType))
              .toList());
    }
    return places;
  }

  private static void addCriteria(
      @Nonnull final List<String> places,
      @Nonnull final String filterName,
      @Nonnull final PolicyMatchFilter filter,
      @Nonnull final String entityType) {
    if (!filter.hasCriteria()) {
      return;
    }
    int index = 0;
    for (PolicyMatchCriterion criterion : filter.getCriteria()) {
      final List<String> naming = valuesNamingType(criterion, entityType);
      if (!naming.isEmpty()) {
        places.add(
            filterName
                + ".criteria["
                + index
                + "]: "
                + criterion.getField()
                + " "
                + criterion.getCondition()
                + " "
                + String.join(",", naming));
      }
      index++;
    }
  }

  @Nonnull
  private static List<String> valuesNamingType(
      @Nonnull final PolicyMatchCriterion criterion, @Nonnull final String entityType) {
    final boolean typeField = isTypeField(criterion.getField());
    final List<String> naming = new ArrayList<>();
    for (String value : criterion.getValues()) {
      if ((typeField && isTypeName(value, entityType))
          || StoredFilterMatching.holdsUrnOf(value, entityType)) {
        naming.add(value);
      }
    }
    if (criterion.hasStructuredPropertyValues()) {
      for (StructuredPropertyCriterionValue property : criterion.getStructuredPropertyValues()) {
        final String propertyUrn = property.getPropertyUrn().toString();
        if (StoredFilterMatching.holdsUrnOf(propertyUrn, entityType)) {
          naming.add(propertyUrn);
        }
        for (String value : property.getValues()) {
          if (StoredFilterMatching.holdsUrnOf(value, entityType)) {
            naming.add(value);
          }
        }
      }
    }
    return naming;
  }

  /** Whether {@code field} is matched against the entity type, as {@code PolicyEngine} reads it. */
  private static boolean isTypeField(@Nullable final String field) {
    if (field == null) {
      return false;
    }
    final String upper = field.trim().toUpperCase(Locale.ROOT);
    return EntityFieldType.TYPE.name().equals(upper)
        || EntityFieldType.RESOURCE_TYPE.name().equals(upper);
  }

  private static boolean isTypeName(
      @Nullable final String value, @Nonnull final String entityType) {
    return value != null && value.trim().equalsIgnoreCase(entityType);
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("dataHubPolicyInfo", "/resources"));
  }

  @Override
  @Nonnull
  public ReferenceFix fix() {
    return ReferenceFix.POLICIES;
  }
}
