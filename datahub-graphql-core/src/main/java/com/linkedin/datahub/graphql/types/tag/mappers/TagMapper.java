package com.linkedin.datahub.graphql.types.tag.mappers;

import static com.linkedin.metadata.Constants.*;

import com.linkedin.common.Deprecation;
import com.linkedin.common.Ownership;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.GetMode;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.Tag;
import com.linkedin.datahub.graphql.types.common.mappers.DeprecationMapper;
import com.linkedin.datahub.graphql.types.common.mappers.OwnershipMapper;
import com.linkedin.datahub.graphql.types.common.mappers.StatusMapper;
import com.linkedin.datahub.graphql.types.common.mappers.util.MappingHelper;
import com.linkedin.datahub.graphql.types.mappers.ModelMapper;
import com.linkedin.datahub.graphql.types.structuredproperty.StructuredPropertiesMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.key.TagKey;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.tag.TagProperties;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Maps Pegasus {@link RecordTemplate} objects to objects conforming to the GQL schema.
 *
 * <p>To be replaced by auto-generated mappers implementations
 */
public class TagMapper implements ModelMapper<EntityResponse, Tag> {

  public static final TagMapper INSTANCE = new TagMapper();

  public static Tag map(
      @Nullable final QueryContext context, @Nonnull final EntityResponse entityResponse) {
    return INSTANCE.apply(context, entityResponse);
  }

  @Override
  public Tag apply(
      @Nullable final QueryContext context, @Nonnull final EntityResponse entityResponse) {
    final Tag result = new Tag();
    Urn entityUrn = entityResponse.getUrn();
    result.setUrn(entityResponse.getUrn().toString());
    result.setType(EntityType.TAG);

    final String legacyName = entityResponse.getUrn().getId();
    result.setName(legacyName);

    EnvelopedAspectMap aspectMap = entityResponse.getAspects();
    MappingHelper<Tag> mappingHelper = new MappingHelper<>(aspectMap, result);
    mappingHelper.mapToResult(TAG_KEY_ASPECT_NAME, TagMapper::mapTagKey);
    mappingHelper.mapToResult(TAG_PROPERTIES_ASPECT_NAME, TagMapper::mapTagProperties);
    mappingHelper.mapToResult(
        OWNERSHIP_ASPECT_NAME,
        (tag, dataMap) ->
            tag.setOwnership(OwnershipMapper.map(context, new Ownership(dataMap), entityUrn)));
    mappingHelper.mapToResult(
        DEPRECATION_ASPECT_NAME,
        (tag, dataMap) ->
            tag.setDeprecation(DeprecationMapper.map(context, new Deprecation(dataMap))));
    mappingHelper.mapToResult(
        STATUS_ASPECT_NAME,
        (tag, dataMap) -> tag.setStatus(StatusMapper.map(context, new Status(dataMap))));
    mappingHelper.mapToResult(
        STRUCTURED_PROPERTIES_ASPECT_NAME,
        (tag, dataMap) ->
            tag.setStructuredProperties(
                StructuredPropertiesMapper.map(
                    context, new StructuredProperties(dataMap), entityUrn)));

    if (result.getProperties() != null && result.getProperties().getName() == null) {
      result.getProperties().setName(legacyName);
    }

    return mappingHelper.getResult();
  }

  private static void mapTagKey(@Nonnull Tag tag, @Nonnull DataMap dataMap) {
    TagKey tagKey = new TagKey(dataMap);
    tag.setName(tagKey.getName());
  }

  private static void mapTagProperties(@Nonnull Tag tag, @Nonnull DataMap dataMap) {
    final TagProperties properties = new TagProperties(dataMap);
    final com.linkedin.datahub.graphql.generated.TagProperties graphQlProperties =
        new com.linkedin.datahub.graphql.generated.TagProperties.Builder()
            .setColorHex(properties.getColorHex(GetMode.DEFAULT))
            .setName(properties.getName(GetMode.DEFAULT))
            .setDescription(properties.getDescription(GetMode.DEFAULT))
            .build();
    tag.setProperties(graphQlProperties);
    // Set deprecated top-level description field.
    if (properties.hasDescription()) {
      tag.setDescription(properties.getDescription());
    }
  }
}
