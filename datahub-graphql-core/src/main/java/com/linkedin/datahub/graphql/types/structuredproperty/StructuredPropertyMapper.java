package com.linkedin.datahub.graphql.types.structuredproperty;

import static com.linkedin.metadata.Constants.*;

import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.StringArrayMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.AllowedValue;
import com.linkedin.datahub.graphql.generated.DataPlatform;
import com.linkedin.datahub.graphql.generated.DataTypeEntity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.EntityTypeEntity;
import com.linkedin.datahub.graphql.generated.NumberValue;
import com.linkedin.datahub.graphql.generated.PropertyCardinality;
import com.linkedin.datahub.graphql.generated.StringValue;
import com.linkedin.datahub.graphql.generated.StructuredPropertyDefinition;
import com.linkedin.datahub.graphql.generated.StructuredPropertyEntity;
import com.linkedin.datahub.graphql.generated.StructuredPropertySettings;
import com.linkedin.datahub.graphql.generated.TypeQualifier;
import com.linkedin.datahub.graphql.types.common.mappers.util.MappingHelper;
import com.linkedin.datahub.graphql.types.common.mappers.util.UnknownEnumValues;
import com.linkedin.datahub.graphql.types.entitytype.EntityTypeUrnMapper;
import com.linkedin.datahub.graphql.types.mappers.MapperUtils;
import com.linkedin.datahub.graphql.types.mappers.ModelMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.structured.PropertyValueArray;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class StructuredPropertyMapper
    implements ModelMapper<EntityResponse, StructuredPropertyEntity> {

  private static final String ALLOWED_TYPES = "allowedTypes";

  public static final StructuredPropertyMapper INSTANCE = new StructuredPropertyMapper();

  /** Every aspect a structured property response is built from. */
  public static final Set<String> MAPPED_ASPECTS =
      Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME);

  /** The aspect a response cannot be built without. */
  public static final Set<String> REQUIRED_ASPECTS =
      Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);

  public static StructuredPropertyEntity map(
      @Nullable QueryContext context, @Nonnull final EntityResponse entityResponse) {
    return INSTANCE.apply(context, entityResponse);
  }

  @Override
  public StructuredPropertyEntity apply(
      @Nullable QueryContext queryContext, @Nonnull final EntityResponse entityResponse) {
    final StructuredPropertyEntity result = new StructuredPropertyEntity();
    result.setUrn(entityResponse.getUrn().toString());
    result.setType(EntityType.STRUCTURED_PROPERTY);
    // set the default required values for a structured property in case references are still being
    // cleaned up
    setDefaultProperty(result);
    EnvelopedAspectMap aspectMap = entityResponse.getAspects();
    MappingHelper<StructuredPropertyEntity> mappingHelper = new MappingHelper<>(aspectMap, result);
    mappingHelper.mapToResult(
        STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        (entity, dataMap) -> mapStructuredPropertyDefinition(queryContext, entity, dataMap));
    mappingHelper.mapToResult(
        STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME, (this::mapStructuredPropertySettings));
    return mappingHelper.getResult();
  }

  private void mapStructuredPropertyDefinition(
      @Nullable final QueryContext queryContext,
      @Nonnull StructuredPropertyEntity extendedProperty,
      @Nonnull DataMap dataMap) {
    com.linkedin.structured.StructuredPropertyDefinition gmsDefinition =
        new com.linkedin.structured.StructuredPropertyDefinition(dataMap);
    StructuredPropertyDefinition definition = new StructuredPropertyDefinition();
    definition.setQualifiedName(gmsDefinition.getQualifiedName());
    // MULTIPLE lets the value editor show every stored value of a cardinality a newer version
    // added.
    definition.setCardinality(
        UnknownEnumValues.map(
            PropertyCardinality.class,
            gmsDefinition.getCardinality(),
            PropertyCardinality.MULTIPLE));
    definition.setImmutable(gmsDefinition.isImmutable());
    definition.setValueType(createDataTypeEntity(gmsDefinition.getValueType()));
    if (gmsDefinition.hasDisplayName()) {
      definition.setDisplayName(gmsDefinition.getDisplayName());
    }
    if (gmsDefinition.getDescription() != null) {
      definition.setDescription(gmsDefinition.getDescription());
    }
    if (gmsDefinition.hasAllowedValues()) {
      definition.setAllowedValues(mapAllowedValues(gmsDefinition.getAllowedValues()));
    }
    if (gmsDefinition.hasTypeQualifier()) {
      definition.setTypeQualifier(mapTypeQualifier(queryContext, gmsDefinition.getTypeQualifier()));
    }
    if (gmsDefinition.getCreated() != null) {
      definition.setCreated(MapperUtils.createResolvedAuditStamp(gmsDefinition.getCreated()));
    }
    if (gmsDefinition.getLastModified() != null) {
      definition.setLastModified(
          MapperUtils.createResolvedAuditStamp(gmsDefinition.getLastModified()));
    }
    // A retired entity type is left out until the cleanup removes it from the definition. The
    // update only adds entity types, so a client saving what it was shown can't remove it either.
    definition.setEntityTypes(
        gmsDefinition.getEntityTypes().stream()
            .filter(
                entityTypeUrn ->
                    !EntityTypeUrnMapper.isRetiredEntityType(
                        queryContext, entityTypeUrn.toString()))
            .map(this::createEntityTypeEntity)
            .collect(Collectors.toList()));
    if (gmsDefinition.hasAllowedPlatforms()) {
      definition.setAllowedPlatforms(
          gmsDefinition.getAllowedPlatforms().stream()
              .map(
                  platformUrn -> {
                    final DataPlatform platform = new DataPlatform();
                    platform.setUrn(platformUrn.toString());
                    platform.setType(EntityType.DATA_PLATFORM);
                    return platform;
                  })
              .collect(Collectors.toList()));
    }
    extendedProperty.setDefinition(definition);
  }

  private List<AllowedValue> mapAllowedValues(@Nonnull PropertyValueArray gmsValues) {
    List<AllowedValue> allowedValues = new ArrayList<>();
    gmsValues.forEach(
        value -> {
          final AllowedValue allowedValue = new AllowedValue();
          if (value.getValue().isString()) {
            allowedValue.setValue(new StringValue(value.getValue().getString()));
          } else if (value.getValue().isDouble()) {
            allowedValue.setValue(new NumberValue(value.getValue().getDouble()));
          }
          if (value.getDescription() != null) {
            allowedValue.setDescription(value.getDescription());
          }
          allowedValues.add(allowedValue);
        });
    return allowedValues;
  }

  private void mapStructuredPropertySettings(
      @Nonnull StructuredPropertyEntity extendedProperty, @Nonnull DataMap dataMap) {
    com.linkedin.structured.StructuredPropertySettings gmsSettings =
        new com.linkedin.structured.StructuredPropertySettings(dataMap);
    StructuredPropertySettings settings = new StructuredPropertySettings();

    settings.setIsHidden(gmsSettings.isIsHidden());
    settings.setShowInSearchFilters(gmsSettings.isShowInSearchFilters());
    settings.setShowInAssetSummary(gmsSettings.isShowInAssetSummary());
    settings.setHideInAssetSummaryWhenEmpty(gmsSettings.isHideInAssetSummaryWhenEmpty());
    settings.setShowAsAssetBadge(gmsSettings.isShowAsAssetBadge());
    settings.setShowInColumnsTable(gmsSettings.isShowInColumnsTable());

    extendedProperty.setSettings(settings);
  }

  private DataTypeEntity createDataTypeEntity(final Urn dataTypeUrn) {
    final DataTypeEntity dataType = new DataTypeEntity();
    dataType.setUrn(dataTypeUrn.toString());
    dataType.setType(EntityType.DATA_TYPE);
    return dataType;
  }

  private TypeQualifier mapTypeQualifier(
      @Nullable final QueryContext queryContext, final StringArrayMap gmsTypeQualifier) {
    final TypeQualifier typeQualifier = new TypeQualifier();
    List<String> allowedTypes = gmsTypeQualifier.get(ALLOWED_TYPES);
    if (allowedTypes != null) {
      // A retired entity type is left out, like an invalid one, but it isn't an error.
      allowedTypes =
          allowedTypes.stream()
              .filter(type -> !EntityTypeUrnMapper.isRetiredEntityType(queryContext, type))
              .collect(Collectors.toList());
      // filter out correct allowedTypes
      List<String> validAllowedTypes =
          allowedTypes.stream()
              .filter(EntityTypeUrnMapper::isValidEntityType)
              .collect(Collectors.toList());
      if (validAllowedTypes.size() != allowedTypes.size()) {
        log.error(
            String.format(
                "Property has invalid allowed types set. Current list of allowed types: %s",
                allowedTypes));
      }
      typeQualifier.setAllowedTypes(
          validAllowedTypes.stream()
              .map(this::createEntityTypeEntity)
              .collect(Collectors.toList()));
    }
    return typeQualifier;
  }

  private EntityTypeEntity createEntityTypeEntity(final Urn entityTypeUrn) {
    return createEntityTypeEntity(entityTypeUrn.toString());
  }

  private EntityTypeEntity createEntityTypeEntity(final String entityTypeUrnStr) {
    final EntityTypeEntity entityType = new EntityTypeEntity();
    entityType.setUrn(entityTypeUrnStr);
    entityType.setType(EntityType.ENTITY_TYPE);
    return entityType;
  }

  /*
   * In the case that a property is deleted and the references haven't been cleaned up yet (this process is async)
   * set a default property to prevent APIs breaking. The UI queries for whether the entity exists and it will
   * be filtered out.
   */
  private void setDefaultProperty(final StructuredPropertyEntity result) {
    StructuredPropertyDefinition definition = new StructuredPropertyDefinition();
    definition.setQualifiedName("");
    definition.setCardinality(PropertyCardinality.SINGLE);
    definition.setImmutable(true);
    definition.setValueType(
        createDataTypeEntity(UrnUtils.getUrn("urn:li:dataType:datahub.string")));
    definition.setEntityTypes(
        ImmutableList.of(
            createEntityTypeEntity(UrnUtils.getUrn("urn:li:entityType:datahub.dataset"))));
    result.setDefinition(definition);
  }
}
