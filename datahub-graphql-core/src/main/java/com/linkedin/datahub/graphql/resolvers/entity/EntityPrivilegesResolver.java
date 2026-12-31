package com.linkedin.datahub.graphql.resolvers.entity;

import static com.linkedin.metadata.Constants.WILDCARD_URN;
import static com.linkedin.metadata.authorization.ApiGroup.LINEAGE;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;

import com.datahub.authorization.AuthUtil;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityPrivileges;
import com.linkedin.datahub.graphql.resolvers.assertion.AssertionUtils;
import com.linkedin.datahub.graphql.resolvers.businessattribute.BusinessAttributeAuthorizationUtils;
import com.linkedin.datahub.graphql.resolvers.datacontract.DataContractUtils;
import com.linkedin.datahub.graphql.resolvers.dataproduct.DataProductAuthorizationUtils;
import com.linkedin.datahub.graphql.resolvers.incident.IncidentUtils;
import com.linkedin.datahub.graphql.resolvers.lifecycle.LifecycleStageAssignmentUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.DescriptionUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.DeprecationUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.DomainUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.EmbedUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.GlossaryUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.LabelUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.LinkUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.OwnerUtils;
import com.linkedin.domain.Domains;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.authorization.EntityAspectAuthorizationUtils;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class EntityPrivilegesResolver implements DataFetcher<CompletableFuture<EntityPrivileges>> {

  private final EntityClient _entityClient;

  public EntityPrivilegesResolver(final EntityClient entityClient) {
    _entityClient = entityClient;
  }

  @Override
  public CompletableFuture<EntityPrivileges> get(DataFetchingEnvironment environment) {
    final QueryContext context = environment.getContext();
    final String urnString = ((Entity) environment.getSource()).getUrn();
    final Urn urn = UrnUtils.getUrn(urnString);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          switch (urn.getEntityType()) {
            case Constants.BUSINESS_ATTRIBUTE_ENTITY_NAME:
              return getBusinessAttributePrivileges(urn, context);
            case Constants.GLOSSARY_TERM_ENTITY_NAME:
              return getGlossaryTermPrivileges(urn, context);
            case Constants.GLOSSARY_NODE_ENTITY_NAME:
              return getGlossaryNodePrivileges(urn, context);
            case Constants.DATASET_ENTITY_NAME:
              return getDatasetPrivileges(urn, context);
            case Constants.CHART_ENTITY_NAME:
              return getChartPrivileges(urn, context);
            case Constants.DASHBOARD_ENTITY_NAME:
              return getDashboardPrivileges(urn, context);
            case Constants.DATA_JOB_ENTITY_NAME:
              return getDataJobPrivileges(urn, context);
            case Constants.DOCUMENT_ENTITY_NAME:
              return getDocumentPrivileges(urn, context);
            case Constants.DOMAIN_ENTITY_NAME:
              return getDomainPrivileges(urn, context);
            case Constants.DATA_PRODUCT_ENTITY_NAME:
              return getDataProductPrivileges(urn, context);
            case Constants.QUERY_ENTITY_NAME:
              return getQueryPrivileges(urn, context);
            default:
              log.warn(
                  "Tried to get entity privileges for entity type {}. Adding common privileges only.",
                  urn.getEntityType());
              EntityPrivileges commonPrivileges = new EntityPrivileges();
              addCommonPrivileges(commonPrivileges, urn, context);
              return commonPrivileges;
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private EntityPrivileges getBusinessAttributePrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    result.setCanManageEntity(
        BusinessAttributeAuthorizationUtils.canManageBusinessAttribute(context));
    addCommonPrivileges(result, urn, context);
    return result;
  }

  private EntityPrivileges getGlossaryTermPrivileges(Urn termUrn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    addCommonPrivileges(result, termUrn, context);
    result.setCanManageEntity(false);
    if (GlossaryUtils.canManageGlossaries(context)) {
      result.setCanManageEntity(true);
      return result;
    }
    Urn parentNodeUrn = GlossaryUtils.getParentUrn(termUrn, context, _entityClient);
    if (parentNodeUrn != null) {
      Boolean canManage =
          GlossaryUtils.canManageChildrenEntities(context, parentNodeUrn, _entityClient);
      result.setCanManageEntity(canManage);
    }
    return result;
  }

  private EntityPrivileges getGlossaryNodePrivileges(Urn nodeUrn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    addCommonPrivileges(result, nodeUrn, context);
    result.setCanManageEntity(false);
    if (GlossaryUtils.canManageGlossaries(context)) {
      result.setCanManageEntity(true);
      result.setCanManageChildren(true);
      return result;
    }
    Boolean canManageChildren =
        GlossaryUtils.canManageChildrenEntities(context, nodeUrn, _entityClient);
    result.setCanManageChildren(canManageChildren);

    Urn parentNodeUrn = GlossaryUtils.getParentUrn(nodeUrn, context, _entityClient);
    if (parentNodeUrn != null) {
      Boolean canManage =
          GlossaryUtils.canManageChildrenEntities(context, parentNodeUrn, _entityClient);
      result.setCanManageEntity(canManage);
    }
    return result;
  }

  private boolean canEditEntityLineage(Urn urn, QueryContext context) {
    return AuthUtil.isAuthorizedUrns(context.getOperationContext(), LINEAGE, UPDATE, List.of(urn));
  }

  /**
   * Whether {@code canViewQueries} should read as granted for this entity — delegates to {@link
   * EntityAspectAuthorizationUtils#canViewQueriesOnEntity}, which folds in the escape valve
   * (query-view authorization disabled) and system auth alongside the ordinary per-entity check,
   * matching the same guard {@code ListQueriesResolver}/{@code QueryType} apply before their own
   * subject-dataset lookups.
   */
  private boolean canViewQueries(Urn urn, QueryContext context) {
    return EntityAspectAuthorizationUtils.canViewQueriesOnEntity(
        context.getOperationContext(), urn);
  }

  private EntityPrivileges getDatasetPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    result.setCanEditEmbed(EmbedUtils.isAuthorizedToUpdateEmbedForEntity(urn, context));
    // Schema Field Edits are a bit of a hack.
    result.setCanViewQueries(canViewQueries(urn, context));
    result.setCanEditQueries(AuthorizationUtils.canCreateQuery(ImmutableList.of(urn), context));
    result.setCanEditSchemaFieldTags(
        LabelUtils.isAuthorizedToUpdateTags(
            context, urn, "ignored", Collections.singleton(WILDCARD_URN)));
    result.setCanEditSchemaFieldGlossaryTerms(
        LabelUtils.isAuthorizedToUpdateTerms(context, urn, "ignored"));
    result.setCanEditSchemaFieldDescription(
        DescriptionUtils.isAuthorizedToUpdateFieldDescription(context, urn));
    // Coarse flag. The parent dataset is checked, then this stand-in schema field, so a policy on
    // either can grant. A policy on one real column does not match the stand-in field path.
    result.setCanEditSchemaFieldProperties(
        AuthorizationUtils.canEditStructuredProperties(
            SchemaFieldUtils.generateSchemaFieldUrn(urn, "ignored"),
            context,
            List.of(WILDCARD_URN)));
    result.setCanViewDatasetUsage(AuthorizationUtils.isViewDatasetUsageAuthorized(context, urn));
    result.setCanViewDatasetProfile(
        AuthorizationUtils.isViewDatasetProfileAuthorized(context, urn));
    result.setCanViewDatasetOperations(
        AuthorizationUtils.isViewDatasetOperationsAuthorized(context, urn));
    result.setCanEditDataContract(DataContractUtils.canEditDataContract(context, urn));
    addCommonPrivileges(result, urn, context);
    return result;
  }

  private EntityPrivileges getChartPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    result.setCanEditEmbed(EmbedUtils.isAuthorizedToUpdateEmbedForEntity(urn, context));
    result.setCanViewQueries(canViewQueries(urn, context));
    addCommonPrivileges(result, urn, context);
    return result;
  }

  private EntityPrivileges getDashboardPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    result.setCanEditEmbed(EmbedUtils.isAuthorizedToUpdateEmbedForEntity(urn, context));
    addCommonPrivileges(result, urn, context);
    return result;
  }

  private EntityPrivileges getDataJobPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    result.setCanViewQueries(canViewQueries(urn, context));
    addCommonPrivileges(result, urn, context);
    return result;
  }

  private EntityPrivileges getQueryPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    addCommonPrivileges(result, urn, context);
    result.setCanViewQueries(isQueryEntityViewable(urn, context));
    result.setCanEditDescription(
        DescriptionUtils.isAuthorizedToUpdateQueryDescription(context, urn));
    return result;
  }

  /**
   * A Query entity's statement is visible when query-view authorization is off, for system auth, or
   * when {@link EntityAspectAuthorizationUtils#filterViewableQueryEntities} accepts this URN. That
   * is the same subject-dataset check {@code QueryType} uses before returning the entity.
   */
  private boolean isQueryEntityViewable(Urn urn, QueryContext context) {
    io.datahubproject.metadata.context.OperationContext opContext = context.getOperationContext();
    if (!EntityAspectAuthorizationUtils.isQueryViewAuthorizationEnabled(opContext)
        || opContext.isSystemAuth()) {
      return true;
    }
    return EntityAspectAuthorizationUtils.filterViewableQueryEntities(
            opContext,
            opContext,
            opContext.getAspectRetriever(),
            List.of(urn),
            EntityAspectAuthorizationUtils.requireAllQuerySubjects(opContext))
        .contains(urn);
  }

  private EntityPrivileges getDomainPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    addCommonPrivileges(result, urn, context);
    result.setCanManageDataProducts(
        DataProductAuthorizationUtils.isAuthorizedToManageDataProducts(context, urn));
    return result;
  }

  /**
   * Mirrors the checks in UpdateDataProductResolver, DeleteDataProductResolver and the product-side
   * membership check in BatchSetDataProductResolver.
   */
  private EntityPrivileges getDataProductPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    addCommonPrivileges(result, urn, context);
    boolean canManage;
    try {
      canManage =
          DataProductAuthorizationUtils.isAuthorizedToManageDataProduct(
              context, urn, getDataProductDomains(urn, context));
    } catch (Exception e) {
      // Fail closed: treating a failed read as "no domain" would apply the orphan fallback.
      log.warn("Failed to fetch domains for data product {}", urn, e);
      canManage = false;
    }
    result.setCanManageEntity(canManage);
    // Deleting also falls back to the DELETE privilege on the product itself.
    result.setCanDeleteEntity(canManage || AuthorizationUtils.canDeleteEntity(urn, context));
    return result;
  }

  /** Bypasses the EntityClient cache, matching DataProductService.getDataProductDomains. */
  @Nullable
  private Domains getDataProductDomains(Urn urn, QueryContext context) {
    final Aspect domainsAspect =
        context
            .getOperationContext()
            .getAspectRetriever()
            .getLatestAspectObject(
                context.getOperationContext(), urn, Constants.DOMAINS_ASPECT_NAME);
    return domainsAspect == null ? null : new Domains(domainsAspect.data());
  }

  private EntityPrivileges getDocumentPrivileges(Urn urn, QueryContext context) {
    final EntityPrivileges result = new EntityPrivileges();
    addCommonPrivileges(result, urn, context);
    // Document-specific: editing controls moves; deletion is resolved in addCommonPrivileges.
    result.setCanManageEntity(AuthorizationUtils.canEditDocument(urn, context));
    return result;
  }

  private void addCommonPrivileges(
      @Nonnull EntityPrivileges result, @Nonnull Urn urn, @Nonnull QueryContext context) {
    result.setCanDeleteEntity(
        Constants.DOCUMENT_ENTITY_NAME.equals(urn.getEntityType())
            ? AuthorizationUtils.canDeleteDocument(urn, context)
            : AuthorizationUtils.canDeleteEntity(urn, context));
    result.setCanEditLineage(canEditEntityLineage(urn, context));
    result.setCanEditProperties(
        AuthorizationUtils.canEditStructuredProperties(urn, context, List.of(WILDCARD_URN)));
    result.setCanEditAssertions(
        AssertionUtils.isAuthorizedToEditAssertionFromAssertee(context, urn));
    result.setCanEditAssertionOwners(
        OwnerUtils.isAuthorizedToUpdateAssertionOwnersOnEntity(context, urn));
    result.setCanEditIncidents(IncidentUtils.isAuthorizedToEditIncidentForResource(urn, context));
    result.setCanEditDomains(
        DomainUtils.isAuthorizedToUpdateDomainsForEntity(context, urn, _entityClient));
    result.setCanEditDataProducts(
        DataProductAuthorizationUtils.isAuthorizedToUpdateDataProductsForEntity(context, urn));
    result.setCanEditDeprecation(
        DeprecationUtils.isAuthorizedToUpdateDeprecationForEntity(context, urn));
    result.setCanEditGlossaryTerms(LabelUtils.isAuthorizedToUpdateTerms(context, urn, null));
    result.setCanEditTags(
        LabelUtils.isAuthorizedToUpdateTags(
            context, urn, null, Collections.singleton(WILDCARD_URN)));
    result.setCanEditOwners(OwnerUtils.isAuthorizedToUpdateOwners(context, urn));
    result.setCanEditDescription(DescriptionUtils.isAuthorizedToUpdateDescription(context, urn));
    result.setCanEditLinks(LinkUtils.isAuthorizedToUpdateLinks(context, urn));
    result.setCanManageAssetSummary(AuthorizationUtils.canManageAssetSummary(context, urn));
    result.setCanEditLifecycleStage(
        LifecycleStageAssignmentUtils.canEditLifecycleStage(context, urn));
  }
}
