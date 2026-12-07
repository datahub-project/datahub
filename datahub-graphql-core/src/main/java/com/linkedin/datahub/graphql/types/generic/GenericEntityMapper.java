package com.linkedin.datahub.graphql.types.generic;

import static com.linkedin.datahub.graphql.authorization.AuthorizationUtils.canView;
import static com.linkedin.metadata.Constants.DEPRECATION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DOMAINS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.FORMS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_TAGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOSSARY_TERMS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.INSTITUTIONAL_MEMORY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SUB_TYPES_ASPECT_NAME;

import com.linkedin.common.Deprecation;
import com.linkedin.common.Forms;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.GlossaryTerms;
import com.linkedin.common.InstitutionalMemory;
import com.linkedin.common.Ownership;
import com.linkedin.common.Status;
import com.linkedin.common.SubTypes;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.GenericEntity;
import com.linkedin.datahub.graphql.types.common.mappers.DeprecationMapper;
import com.linkedin.datahub.graphql.types.common.mappers.InstitutionalMemoryMapper;
import com.linkedin.datahub.graphql.types.common.mappers.OwnershipMapper;
import com.linkedin.datahub.graphql.types.common.mappers.StatusMapper;
import com.linkedin.datahub.graphql.types.common.mappers.SubTypesMapper;
import com.linkedin.datahub.graphql.types.common.mappers.util.MappingHelper;
import com.linkedin.datahub.graphql.types.domain.DomainAssociationMapper;
import com.linkedin.datahub.graphql.types.form.FormsMapper;
import com.linkedin.datahub.graphql.types.glossary.mappers.GlossaryTermsMapper;
import com.linkedin.datahub.graphql.types.structuredproperty.StructuredPropertiesMapper;
import com.linkedin.datahub.graphql.types.tag.mappers.GlobalTagsMapper;
import com.linkedin.domain.Domains;
import com.linkedin.entity.EntityResponse;
import com.linkedin.structured.StructuredProperties;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Maps an entity of a plugin-defined type to {@link GenericEntity}. A plugin entity that registers
 * a standard aspect stores it in the standard class, so the standard mappers apply.
 */
public class GenericEntityMapper {

  /** The standard aspects {@link GenericEntity} has typed fields for. */
  public static final Set<String> STANDARD_ASPECTS =
      Set.of(
          OWNERSHIP_ASPECT_NAME,
          INSTITUTIONAL_MEMORY_ASPECT_NAME,
          DEPRECATION_ASPECT_NAME,
          STATUS_ASPECT_NAME,
          GLOBAL_TAGS_ASPECT_NAME,
          GLOSSARY_TERMS_ASPECT_NAME,
          DOMAINS_ASPECT_NAME,
          STRUCTURED_PROPERTIES_ASPECT_NAME,
          FORMS_ASPECT_NAME,
          SUB_TYPES_ASPECT_NAME);

  private GenericEntityMapper() {}

  @Nonnull
  public static GenericEntity map(
      @Nullable final QueryContext context, @Nonnull final EntityResponse entityResponse) {
    final Urn urn = entityResponse.getUrn();
    final GenericEntity result = new GenericEntity();
    result.setUrn(urn.toString());
    result.setType(EntityType.OTHER);
    result.setEntityName(entityResponse.getEntityName());

    final MappingHelper<GenericEntity> mappingHelper =
        new MappingHelper<>(entityResponse.getAspects(), result);
    mappingHelper.mapToResult(
        OWNERSHIP_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setOwnership(OwnershipMapper.map(context, new Ownership(dataMap), urn)));
    mappingHelper.mapToResult(
        INSTITUTIONAL_MEMORY_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setInstitutionalMemory(
                InstitutionalMemoryMapper.map(context, new InstitutionalMemory(dataMap), urn)));
    mappingHelper.mapToResult(
        DEPRECATION_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setDeprecation(DeprecationMapper.map(context, new Deprecation(dataMap))));
    mappingHelper.mapToResult(
        STATUS_ASPECT_NAME,
        (entity, dataMap) -> entity.setStatus(StatusMapper.map(context, new Status(dataMap))));
    mappingHelper.mapToResult(
        GLOBAL_TAGS_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setTags(GlobalTagsMapper.map(context, new GlobalTags(dataMap), urn)));
    mappingHelper.mapToResult(
        GLOSSARY_TERMS_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setGlossaryTerms(
                GlossaryTermsMapper.map(context, new GlossaryTerms(dataMap), urn)));
    mappingHelper.mapToResult(
        DOMAINS_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setDomain(
                DomainAssociationMapper.map(context, new Domains(dataMap), urn.toString())));
    mappingHelper.mapToResult(
        STRUCTURED_PROPERTIES_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setStructuredProperties(
                StructuredPropertiesMapper.map(context, new StructuredProperties(dataMap), urn)));
    mappingHelper.mapToResult(
        FORMS_ASPECT_NAME,
        (entity, dataMap) -> entity.setForms(FormsMapper.map(new Forms(dataMap), urn.toString())));
    mappingHelper.mapToResult(
        SUB_TYPES_ASPECT_NAME,
        (entity, dataMap) ->
            entity.setSubTypes(SubTypesMapper.map(context, new SubTypes(dataMap))));

    if (context != null && !canView(context.getOperationContext(), urn)) {
      final GenericEntity restricted =
          AuthorizationUtils.restrictEntity(result, GenericEntity.class);
      // The urn names the type, so the registry name reveals nothing more.
      restricted.setEntityName(result.getEntityName());
      return restricted;
    }
    return result;
  }
}
