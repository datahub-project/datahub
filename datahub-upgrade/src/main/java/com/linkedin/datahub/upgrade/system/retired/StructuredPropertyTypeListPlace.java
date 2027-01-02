package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;

import com.datahub.util.RecordUtils;
import com.linkedin.common.Status;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.structured.StructuredPropertyDefinition;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Removes a retired entity type from structured property definitions:
 *
 * <ul>
 *   <li>{@code entityTypes}, the types the property applies to: the type's {@code
 *       urn:li:entityType:datahub.<type>} goes, and the list may be left empty, so the property
 *       applies to no type;
 *   <li>{@code typeQualifier.allowedTypes}, the types a urn value may have: the type goes while
 *       other types stay in the list.
 * </ul>
 *
 * <p>A definition is left, with the reason, when the type is the only one in {@code allowedTypes},
 * since a property with no allowed types accepts urns of any type, when an {@code allowedValues}
 * entry is a urn of the type, since removing an allowed value needs a new version of the
 * definition, or when the definition is soft-deleted, since a soft-deleted definition can't be
 * changed. An admin edits or deletes it.
 */
public class StructuredPropertyTypeListPlace extends TypeListPlace<StructuredPropertyDefinition> {

  static final String ID = "structuredPropertyTypes";

  static final String ENTITY_TYPES_FIELD =
      STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME + ".entityTypes";
  static final String ALLOWED_TYPES_FIELD =
      STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME + ".typeQualifier.allowedTypes";
  static final String ALLOWED_VALUES_FIELD =
      STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME + ".allowedValues";

  static final String ALLOWED_TYPES_ONLY_REASON =
      "the type is the property's only allowed type, and a property with no allowed types accepts"
          + " urns of any type";
  static final String ALLOWED_VALUE_REASON =
      "an allowed value is a urn of the type, and removing an allowed value needs a new version of"
          + " the definition";
  static final String SOFT_DELETED_REASON =
      "the definition is soft-deleted, and a soft-deleted definition can't be changed";

  private static final String ALLOWED_TYPES = "allowedTypes";

  public StructuredPropertyTypeListPlace(@Nonnull final AspectDao aspectDao) {
    super(
        ID,
        "structured property definitions' entityTypes and typeQualifier.allowedTypes",
        aspectDao,
        STRUCTURED_PROPERTY_ENTITY_NAME,
        STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        StructuredPropertyDefinition.class,
        Set.of(STATUS_ASPECT_NAME));
  }

  @Nonnull
  @Override
  protected List<Hit> hits(@Nonnull final DataMap data, @Nonnull final String entityType) {
    final List<Hit> hits = new ArrayList<>();
    final DataList entityTypes = list(data, "entityTypes");
    if (anyNaming(entityTypes, entityType)) {
      hits.add(new Hit(ENTITY_TYPES_FIELD, "/entityTypes", entityTypes, null));
    }
    final DataList allowedTypes = list(map(data, "typeQualifier"), ALLOWED_TYPES);
    if (anyNaming(allowedTypes, entityType)) {
      hits.add(
          new Hit(
              ALLOWED_TYPES_FIELD,
              "/typeQualifier/allowedTypes",
              allowedTypes,
              onlyNaming(allowedTypes, entityType) ? ALLOWED_TYPES_ONLY_REASON : null));
    }
    final boolean allowedValueOfType =
        records(data, "allowedValues").stream()
            .map(allowed -> map(allowed, "value"))
            .anyMatch(
                value ->
                    value != null
                        && value.get("string") instanceof String urn
                        && StoredFilterMatching.isUrnOf(urn, entityType));
    if (allowedValueOfType) {
      hits.add(
          new Hit(
              ALLOWED_VALUES_FIELD, "/allowedValues/*/value/string", null, ALLOWED_VALUE_REASON));
    }
    return hits;
  }

  @Nullable
  @Override
  protected String leaveReason(@Nonnull final Map<String, EntityAspect> others) {
    final EntityAspect status = others.get(STATUS_ASPECT_NAME);
    if (status == null || status.getMetadata() == null) {
      return null;
    }
    try {
      return RecordUtils.toRecordTemplate(Status.class, status.getMetadata()).isRemoved()
          ? SOFT_DELETED_REASON
          : null;
    } catch (RuntimeException e) {
      return "couldn't read its status: " + DeleteRetiredEntitiesStep.describe(e);
    }
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(
        CoveredField.field("propertyDefinition", "/entityTypes"),
        CoveredField.field("propertyDefinition", "/typeQualifier"),
        CoveredField.field("propertyDefinition", "/allowedValues"));
  }
}
