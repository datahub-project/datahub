package com.linkedin.datahub.graphql.types.dataproduct.mappers;

import static com.linkedin.datahub.graphql.authorization.AuthorizationUtils.canView;
import static com.linkedin.metadata.Constants.ACCESS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.APPLICATION_MEMBERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.ASSET_SETTINGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DEPRECATION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DOMAINS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.FORMS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_TAGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOSSARY_TERMS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INSTITUTIONAL_MEMORY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;

import com.linkedin.application.Applications;
import com.linkedin.common.Access;
import com.linkedin.common.Deprecation;
import com.linkedin.common.Forms;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.GlossaryTerms;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.Ownership;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.generated.DataProduct;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.ResolvedAuditStamp;
import com.linkedin.datahub.graphql.types.application.ApplicationAssociationMapper;
import com.linkedin.datahub.graphql.types.common.mappers.AssetSettingsMapper;
import com.linkedin.datahub.graphql.types.common.mappers.CustomPropertiesMapper;
import com.linkedin.datahub.graphql.types.common.mappers.DeprecationMapper;
import com.linkedin.datahub.graphql.types.common.mappers.InstitutionalMemoryMapper;
import com.linkedin.datahub.graphql.types.common.mappers.OwnershipMapper;
import com.linkedin.datahub.graphql.types.common.mappers.util.MappingHelper;
import com.linkedin.datahub.graphql.types.domain.DomainAssociationMapper;
import com.linkedin.datahub.graphql.types.form.FormsMapper;
import com.linkedin.datahub.graphql.types.glossary.mappers.GlossaryTermsMapper;
import com.linkedin.datahub.graphql.types.mappers.ModelMapper;
import com.linkedin.datahub.graphql.types.rolemetadata.mappers.AccessMapper;
import com.linkedin.datahub.graphql.types.structuredproperty.StructuredPropertiesMapper;
import com.linkedin.datahub.graphql.types.tag.mappers.GlobalTagsMapper;
import com.linkedin.datahub.graphql.types.versioning.VersionPropertiesMapper;
import com.linkedin.datahub.graphql.util.EntityResponseUtils;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.domain.Domains;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.settings.asset.AssetSettings;
import com.linkedin.structured.StructuredProperties;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

public class DataProductMapper implements ModelMapper<EntityResponse, DataProduct> {

  public static final DataProductMapper INSTANCE = new DataProductMapper();

  public static DataProduct map(
      @Nullable final QueryContext context, @Nonnull final EntityResponse entityResponse) {
    return INSTANCE.apply(context, entityResponse);
  }

  @Override
  public DataProduct apply(
      @Nullable final QueryContext context, @Nonnull final EntityResponse entityResponse) {
    final DataProduct result = new DataProduct();
    Urn entityUrn = entityResponse.getUrn();

    result.setUrn(entityResponse.getUrn().toString());
    result.setType(EntityType.DATA_PRODUCT);

    // Getting of created timestamp from key aspect as we can't get this data in default way
    ResolvedAuditStamp createdAuditStampFromKeyAspect =
        EntityResponseUtils.extractAspectCreatedAuditStamp(
            entityResponse, DATA_PRODUCT_KEY_ASPECT_NAME);

    EnvelopedAspectMap aspectMap = entityResponse.getAspects();
    MappingHelper<DataProduct> mappingHelper = new MappingHelper<>(aspectMap, result);
    mappingHelper.mapToResult(
        DATA_PRODUCT_PROPERTIES_ASPECT_NAME,
        (dataProduct, dataMap) ->
            mapDataProductProperties(
                dataProduct, dataMap, entityUrn, createdAuditStampFromKeyAspect));
    mappingHelper.mapToResult(
        VERSION_PROPERTIES_ASPECT_NAME,
        (dataProduct, dataMap) ->
            dataProduct.setVersionProperties(
                VersionPropertiesMapper.map(context, entityUrn, new VersionProperties(dataMap))));
    mappingHelper.mapToResult(
        GLOBAL_TAGS_ASPECT_NAME,
        (dataProduct, dataMap) ->
            dataProduct.setTags(GlobalTagsMapper.map(context, new GlobalTags(dataMap), entityUrn)));
    mappingHelper.mapToResult(
        GLOSSARY_TERMS_ASPECT_NAME,
        (dataProduct, dataMap) ->
            dataProduct.setGlossaryTerms(
                GlossaryTermsMapper.map(context, new GlossaryTerms(dataMap), entityUrn)));
    mappingHelper.mapToResult(
        DOMAINS_ASPECT_NAME,
        (dataProduct, dataMap) ->
            dataProduct.setDomain(
                DomainAssociationMapper.map(context, new Domains(dataMap), dataProduct.getUrn())));
    mappingHelper.mapToResult(
        OWNERSHIP_ASPECT_NAME,
        (dataProduct, dataMap) ->
            dataProduct.setOwnership(
                OwnershipMapper.map(context, new Ownership(dataMap), entityUrn)));
    mappingHelper.mapToResult(
        INSTITUTIONAL_MEMORY_ASPECT_NAME,
        (dataProduct, dataMap) ->
            dataProduct.setInstitutionalMemory(
                InstitutionalMemoryMapper.map(
                    context, new InstitutionalMemory(dataMap), entityUrn)));
    mappingHelper.mapToResult(
        STRUCTURED_PROPERTIES_ASPECT_NAME,
        ((entity, dataMap) ->
            entity.setStructuredProperties(
                StructuredPropertiesMapper.map(
                    context, new StructuredProperties(dataMap), entityUrn))));
    mappingHelper.mapToResult(
        FORMS_ASPECT_NAME,
        ((entity, dataMap) ->
            entity.setForms(FormsMapper.map(new Forms(dataMap), entityUrn.toString()))));
    mappingHelper.mapToResult(
        APPLICATION_MEMBERSHIP_ASPECT_NAME,
        (dataProduct, dataMap) -> mapApplicationAssociation(context, dataProduct, dataMap));
    mappingHelper.mapToResult(
        DEPRECATION_ASPECT_NAME,
        (dataProduct, dataMap) ->
            dataProduct.setDeprecation(DeprecationMapper.map(context, new Deprecation(dataMap))));
    mappingHelper.mapToResult(
        ASSET_SETTINGS_ASPECT_NAME,
        ((entity, dataMap) ->
            entity.setSettings(AssetSettingsMapper.map(new AssetSettings(dataMap)))));
    mappingHelper.mapToResult(
        ACCESS_ASPECT_NAME,
        ((dataProduct, dataMap) ->
            dataProduct.setAccess(AccessMapper.map(new Access(dataMap), entityUrn))));

    if (context != null && !canView(context.getOperationContext(), entityUrn)) {
      return AuthorizationUtils.restrictEntity(result, DataProduct.class);
    } else {
      return result;
    }
  }

  private void mapDataProductProperties(
      @Nonnull DataProduct dataProduct,
      @Nonnull DataMap dataMap,
      @Nonnull Urn urn,
      final ResolvedAuditStamp createdAuditStamp) {
    DataProductProperties dataProductProperties = new DataProductProperties(dataMap);
    com.linkedin.datahub.graphql.generated.DataProductProperties properties =
        new com.linkedin.datahub.graphql.generated.DataProductProperties();

    final String name =
        dataProductProperties.hasName() ? dataProductProperties.getName() : urn.getId();
    properties.setName(name);
    properties.setDescription(dataProductProperties.getDescription());
    if (dataProductProperties.hasExternalUrl()) {
      properties.setExternalUrl(dataProductProperties.getExternalUrl().toString());
    }
    if (dataProductProperties.hasAssets()) {
      properties.setNumAssets(dataProductProperties.getAssets().size());
    } else {
      properties.setNumAssets(0);
    }
    properties.setCustomProperties(
        CustomPropertiesMapper.map(
            dataProductProperties.getCustomProperties(), UrnUtils.getUrn(dataProduct.getUrn())));

    properties.setCreatedOn(createdAuditStamp);

    if (dataProductProperties.hasParentDataProduct()
        && dataProductProperties.getParentDataProduct() != null) {
      final DataProduct parentStub = new DataProduct();
      parentStub.setUrn(dataProductProperties.getParentDataProduct().toString());
      parentStub.setType(EntityType.DATA_PRODUCT);
      properties.setParentDataProduct(parentStub);
    }

    dataProduct.setProperties(properties);
  }

  private static void mapApplicationAssociation(
      @Nullable final QueryContext context,
      @Nonnull DataProduct dataProduct,
      @Nonnull DataMap dataMap) {
    final Applications applications = new Applications(dataMap);
    final java.util.List<com.linkedin.datahub.graphql.generated.ApplicationAssociation>
        applicationAssociations =
            ApplicationAssociationMapper.mapList(context, applications, dataProduct.getUrn());
    dataProduct.setApplications(applicationAssociations);
    if (applicationAssociations != null && !applicationAssociations.isEmpty()) {
      dataProduct.setApplication(applicationAssociations.get(0));
    }
  }
}
