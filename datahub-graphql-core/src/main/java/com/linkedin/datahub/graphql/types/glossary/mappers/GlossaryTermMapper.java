package com.linkedin.datahub.graphql.types.glossary.mappers;

import static com.linkedin.datahub.graphql.authorization.AuthorizationUtils.canView;
import static com.linkedin.metadata.Constants.*;

import com.linkedin.application.Applications;
import com.linkedin.common.Deprecation;
import com.linkedin.common.DisplayProperties;
import com.linkedin.common.Forms;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.Ownership;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.GlossaryTerm;
import com.linkedin.datahub.graphql.generated.ResolvedAuditStamp;
import com.linkedin.datahub.graphql.types.application.ApplicationAssociationMapper;
import com.linkedin.datahub.graphql.types.common.mappers.AssetSettingsMapper;
import com.linkedin.datahub.graphql.types.common.mappers.DeprecationMapper;
import com.linkedin.datahub.graphql.types.common.mappers.DisplayPropertiesMapper;
import com.linkedin.datahub.graphql.types.common.mappers.InstitutionalMemoryMapper;
import com.linkedin.datahub.graphql.types.common.mappers.OwnershipMapper;
import com.linkedin.datahub.graphql.types.common.mappers.StatusMapper;
import com.linkedin.datahub.graphql.types.common.mappers.util.MappingHelper;
import com.linkedin.datahub.graphql.types.domain.DomainAssociationMapper;
import com.linkedin.datahub.graphql.types.form.FormsMapper;
import com.linkedin.datahub.graphql.types.glossary.GlossaryTermUtils;
import com.linkedin.datahub.graphql.types.mappers.ModelMapper;
import com.linkedin.datahub.graphql.types.structuredproperty.StructuredPropertiesMapper;
import com.linkedin.datahub.graphql.types.tag.mappers.GlobalTagsMapper;
import com.linkedin.datahub.graphql.types.versioning.VersionPropertiesMapper;
import com.linkedin.datahub.graphql.util.EntityResponseUtils;
import com.linkedin.domain.Domains;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.glossary.GlossaryTermInfo;
import com.linkedin.metadata.key.GlossaryTermKey;
import com.linkedin.settings.asset.AssetSettings;
import com.linkedin.structured.StructuredProperties;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Maps Pegasus {@link RecordTemplate} objects to objects conforming to the GQL schema.
 *
 * <p>To be replaced by auto-generated mappers implementations
 */
public class GlossaryTermMapper implements ModelMapper<EntityResponse, GlossaryTerm> {

  public static final GlossaryTermMapper INSTANCE = new GlossaryTermMapper();

  public static GlossaryTerm map(
      @Nullable QueryContext context, @Nonnull final EntityResponse entityResponse) {
    return INSTANCE.apply(context, entityResponse);
  }

  @Override
  public GlossaryTerm apply(
      @Nullable QueryContext context, @Nonnull final EntityResponse entityResponse) {
    GlossaryTerm result = new GlossaryTerm();
    Urn entityUrn = entityResponse.getUrn();

    result.setUrn(entityResponse.getUrn().toString());
    result.setType(EntityType.GLOSSARY_TERM);
    final String legacyName =
        GlossaryTermUtils.getGlossaryTermName(entityResponse.getUrn().getId());

    // Getting of created timestamp from key aspect as we can't get this data in default way
    ResolvedAuditStamp createdAuditStampFromKeyAspect =
        EntityResponseUtils.extractAspectCreatedAuditStamp(
            entityResponse, GLOSSARY_TERM_KEY_ASPECT_NAME);

    EnvelopedAspectMap aspectMap = entityResponse.getAspects();
    MappingHelper<GlossaryTerm> mappingHelper = new MappingHelper<>(aspectMap, result);
    mappingHelper.mapToResult(GLOSSARY_TERM_KEY_ASPECT_NAME, this::mapGlossaryTermKey);
    mappingHelper.mapToResult(
        GLOSSARY_TERM_INFO_ASPECT_NAME,
        (glossaryTerm, dataMap) ->
            glossaryTerm.setGlossaryTermInfo(
                GlossaryTermInfoMapper.map(new GlossaryTermInfo(dataMap), entityUrn)));
    mappingHelper.mapToResult(
        GLOSSARY_TERM_INFO_ASPECT_NAME,
        (glossaryTerm, dataMap) ->
            glossaryTerm.setProperties(
                GlossaryTermPropertiesMapper.map(
                    new GlossaryTermInfo(dataMap), entityUrn, createdAuditStampFromKeyAspect)));
    mappingHelper.mapToResult(
        OWNERSHIP_ASPECT_NAME,
        (glossaryTerm, dataMap) ->
            glossaryTerm.setOwnership(
                OwnershipMapper.map(context, new Ownership(dataMap), entityUrn)));
    mappingHelper.mapToResult(
        GLOBAL_TAGS_ASPECT_NAME,
        (glossaryTerm, dataMap) ->
            glossaryTerm.setTags(
                GlobalTagsMapper.map(context, new GlobalTags(dataMap), entityUrn)));
    mappingHelper.mapToResult(context, DOMAINS_ASPECT_NAME, this::mapDomains);
    mappingHelper.mapToResult(
        DEPRECATION_ASPECT_NAME,
        (glossaryTerm, dataMap) ->
            glossaryTerm.setDeprecation(DeprecationMapper.map(context, new Deprecation(dataMap))));
    mappingHelper.mapToResult(
        INSTITUTIONAL_MEMORY_ASPECT_NAME,
        (dataset, dataMap) ->
            dataset.setInstitutionalMemory(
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
        (glossaryTerm, dataMap) -> mapApplicationAssociation(context, glossaryTerm, dataMap));
    mappingHelper.mapToResult(
        ASSET_SETTINGS_ASPECT_NAME,
        ((entity, dataMap) ->
            entity.setSettings(AssetSettingsMapper.map(new AssetSettings(dataMap)))));
    mappingHelper.mapToResult(
        DISPLAY_PROPERTIES_ASPECT_NAME,
        ((glossaryTerm, dataMap) ->
            glossaryTerm.setDisplayProperties(
                DisplayPropertiesMapper.map(context, new DisplayProperties(dataMap)))));
    mappingHelper.mapToResult(
        STATUS_ASPECT_NAME,
        (glossaryTerm, dataMap) ->
            glossaryTerm.setStatus(StatusMapper.map(context, new Status(dataMap))));
    mappingHelper.mapToResult(
        VERSION_PROPERTIES_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setVersionProperties(
                VersionPropertiesMapper.map(context, entityUrn, new VersionProperties(dataMap))));

    // If there's no name property, resort to the legacy name computation.
    if (result.getGlossaryTermInfo() != null && result.getGlossaryTermInfo().getName() == null) {
      result.getGlossaryTermInfo().setName(legacyName);
    }
    if (result.getProperties() != null && result.getProperties().getName() == null) {
      result.getProperties().setName(legacyName);
    }
    if (context != null && !canView(context.getOperationContext(), entityUrn)) {
      return AuthorizationUtils.restrictEntity(mappingHelper.getResult(), GlossaryTerm.class);
    } else {
      return mappingHelper.getResult();
    }
  }

  private void mapGlossaryTermKey(@Nonnull GlossaryTerm glossaryTerm, @Nonnull DataMap dataMap) {
    GlossaryTermKey glossaryTermKey = new GlossaryTermKey(dataMap);
    glossaryTerm.setName(GlossaryTermUtils.getGlossaryTermName(glossaryTermKey.getName()));
    glossaryTerm.setHierarchicalName(glossaryTermKey.getName());
  }

  private void mapDomains(
      @Nullable QueryContext context,
      @Nonnull GlossaryTerm glossaryTerm,
      @Nonnull DataMap dataMap) {
    final Domains domains = new Domains(dataMap);
    glossaryTerm.setDomain(DomainAssociationMapper.map(context, domains, glossaryTerm.getUrn()));
  }

  private static void mapApplicationAssociation(
      @Nullable final QueryContext context,
      @Nonnull GlossaryTerm glossaryTerm,
      @Nonnull DataMap dataMap) {
    final Applications applications = new Applications(dataMap);
    final java.util.List<com.linkedin.datahub.graphql.generated.ApplicationAssociation>
        applicationAssociations =
            ApplicationAssociationMapper.mapList(context, applications, glossaryTerm.getUrn());
    glossaryTerm.setApplications(applicationAssociations);
    if (applicationAssociations != null && !applicationAssociations.isEmpty()) {
      glossaryTerm.setApplication(applicationAssociations.get(0));
    }
  }
}
