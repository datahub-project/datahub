package com.linkedin.datahub.graphql.types.datatype;

import static com.linkedin.metadata.Constants.DATA_TYPE_INFO_ASPECT_NAME;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.linkedin.data.DataMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.DataTypeEntity;
import com.linkedin.datahub.graphql.generated.DataTypeInfo;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.types.common.mappers.util.MappingHelper;
import com.linkedin.datahub.graphql.types.mappers.ModelMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.utils.UnknownDataGuard;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

public class DataTypeEntityMapper implements ModelMapper<EntityResponse, DataTypeEntity> {

  public static final DataTypeEntityMapper INSTANCE = new DataTypeEntityMapper();

  private static final UnknownDataGuard NO_TYPE_ENTITY =
      UnknownDataGuard.forSite(DataTypeEntityMapper.class, "value type with no type entity");

  public static DataTypeEntity map(
      @Nullable QueryContext context, @Nonnull final EntityResponse entityResponse) {
    return INSTANCE.apply(context, entityResponse);
  }

  @Override
  public DataTypeEntity apply(
      @Nullable QueryContext context, @Nonnull final EntityResponse entityResponse) {
    final DataTypeEntity result = new DataTypeEntity();
    result.setUrn(entityResponse.getUrn().toString());
    result.setType(EntityType.DATA_TYPE);
    EnvelopedAspectMap aspectMap = entityResponse.getAspects();
    MappingHelper<DataTypeEntity> mappingHelper = new MappingHelper<>(aspectMap, result);
    mappingHelper.mapToResult(DATA_TYPE_INFO_ASPECT_NAME, this::mapDataTypeInfo);

    // Set the standard Type ENUM for the data type.
    if (result.getInfo() != null) {
      result.getInfo().setType(DataTypeUrnMapper.getType(entityResponse.getUrn().toString()));
    } else if (handling().toleratesUnknownEntityAspect()) {
      // A value type a newer version added has no type entity here; info is non-null in GraphQL.
      result.setInfo(fallbackInfo(entityResponse));
    }
    return mappingHelper.getResult();
  }

  @Nonnull
  private static DataTypeInfo fallbackInfo(@Nonnull final EntityResponse entityResponse) {
    final String id = entityResponse.getUrn().getId();
    NO_TYPE_ENTITY.invalid(
        "dataTypeInfo", "no info for this value type; shown as OTHER", entityResponse.getUrn());
    final DataTypeInfo info = new DataTypeInfo();
    info.setType(DataTypeUrnMapper.getType(entityResponse.getUrn().toString()));
    info.setQualifiedName(id);
    info.setDisplayName(id);
    return info;
  }

  private void mapDataTypeInfo(@Nonnull DataTypeEntity dataType, @Nonnull DataMap dataMap) {
    com.linkedin.datatype.DataTypeInfo gmsInfo = new com.linkedin.datatype.DataTypeInfo(dataMap);
    DataTypeInfo info = new DataTypeInfo();
    info.setQualifiedName(gmsInfo.getQualifiedName());
    if (gmsInfo.getDisplayName() != null) {
      info.setDisplayName(gmsInfo.getDisplayName());
    }
    if (gmsInfo.getDescription() != null) {
      info.setDescription(gmsInfo.getDescription());
    }
    dataType.setInfo(info);
  }
}
