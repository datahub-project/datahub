package com.linkedin.datahub.graphql.resolvers.module;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;

import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.DataHubPageModule;
import com.linkedin.datahub.graphql.generated.DataHubPageModuleType;
import com.linkedin.datahub.graphql.generated.LinkModuleParamsInput;
import com.linkedin.datahub.graphql.generated.PageModuleScope;
import com.linkedin.datahub.graphql.generated.UpsertPageModuleInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.types.module.PageModuleMapper;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.service.PageModuleService;
import com.linkedin.module.DataHubPageModuleParams;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
public class UpsertPageModuleResolver implements DataFetcher<CompletableFuture<DataHubPageModule>> {

  private static final Set<String> REQUIRED_ASPECTS =
      Set.of(com.linkedin.metadata.Constants.DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME);

  private final PageModuleService _pageModuleService;

  @Override
  public CompletableFuture<DataHubPageModule> get(DataFetchingEnvironment environment)
      throws Exception {
    final QueryContext context = environment.getContext();
    final UpsertPageModuleInput input =
        bindArgument(environment.getArgument("input"), UpsertPageModuleInput.class);

    String urn = input.getUrn();
    String name = input.getName();
    DataHubPageModuleType type = input.getType();
    PageModuleScope scope = input.getScope();
    com.linkedin.datahub.graphql.generated.PageModuleParamsInput paramsInput = input.getParams();

    if (input.getScope().equals(PageModuleScope.GLOBAL)
        && !AuthorizationUtils.canManageHomePageTemplates(context)) {
      throw new AuthorizationException("User does not have permission to update global modules.");
    }

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            // Map GraphQL input to GMS types
            com.linkedin.module.DataHubPageModuleType gmsType =
                com.linkedin.module.DataHubPageModuleType.valueOf(type.toString());
            com.linkedin.module.PageModuleScope gmsScope =
                com.linkedin.module.PageModuleScope.valueOf(scope.toString());
            DataHubPageModuleParams gmsParams = mapParamsInput(paramsInput);

            validateInput(gmsType, gmsParams);

            final Urn moduleUrn =
                _pageModuleService.upsertPageModule(
                    context.getOperationContext(), urn, name, gmsType, gmsScope, gmsParams);

            return PageModuleMapper.map(
                context,
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    WrittenEntity.withoutAspects(moduleUrn),
                    REQUIRED_ASPECTS,
                    REQUIRED_ASPECTS,
                    _pageModuleService::getPageModuleEntityResponse));
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format(
                    "Failed to perform upsert page module update against input %s", input),
                e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  @Nonnull
  private DataHubPageModuleParams mapParamsInput(
      com.linkedin.datahub.graphql.generated.PageModuleParamsInput paramsInput) {
    DataHubPageModuleParams gmsParams = new DataHubPageModuleParams();

    if (paramsInput.getLinkParams() != null) {
      LinkModuleParamsInput inputValues = paramsInput.getLinkParams();
      com.linkedin.module.LinkModuleParams linkParams = new com.linkedin.module.LinkModuleParams();

      linkParams.setLinkUrl(inputValues.getLinkUrl());

      if (inputValues.getImageUrl() != null) {
        linkParams.setImageUrl(inputValues.getImageUrl());
      }
      if (inputValues.getDescription() != null) {
        linkParams.setDescription(inputValues.getDescription());
      }

      gmsParams.setLinkParams(linkParams);
    }

    if (paramsInput.getRichTextParams() != null) {
      com.linkedin.module.RichTextModuleParams richTextParams =
          new com.linkedin.module.RichTextModuleParams();
      richTextParams.setContent(paramsInput.getRichTextParams().getContent());
      gmsParams.setRichTextParams(richTextParams);
    }

    if (paramsInput.getAssetCollectionParams() != null) {
      com.linkedin.module.AssetCollectionModuleParams assetCollectionParams =
          new com.linkedin.module.AssetCollectionModuleParams();

      List<Urn> urns =
          paramsInput.getAssetCollectionParams().getAssetUrns().stream()
              .map(UrnUtils::getUrn)
              .collect(Collectors.toList());

      UrnArray urnArray = new UrnArray(urns);

      assetCollectionParams.setAssetUrns(urnArray);

      if (paramsInput.getAssetCollectionParams().getDynamicFilterJson() != null) {
        assetCollectionParams.setDynamicFilterJson(
            paramsInput.getAssetCollectionParams().getDynamicFilterJson());
      }

      gmsParams.setAssetCollectionParams(assetCollectionParams);
    }

    if (paramsInput.getHierarchyViewParams() != null) {
      com.linkedin.module.HierarchyModuleParams hierarchyViewParams =
          new com.linkedin.module.HierarchyModuleParams();
      if (paramsInput.getHierarchyViewParams().getAssetUrns() != null) {
        hierarchyViewParams.setAssetUrns(
            new UrnArray(
                paramsInput.getHierarchyViewParams().getAssetUrns().stream()
                    .map(UrnUtils::getUrn)
                    .collect(Collectors.toList())));
      }

      hierarchyViewParams.setShowRelatedEntities(
          paramsInput.getHierarchyViewParams().getShowRelatedEntities());

      if (paramsInput.getHierarchyViewParams().getRelatedEntitiesFilterJson() != null) {
        hierarchyViewParams.setRelatedEntitiesFilterJson(
            paramsInput.getHierarchyViewParams().getRelatedEntitiesFilterJson());
      }

      gmsParams.setHierarchyViewParams(hierarchyViewParams);
    }

    return gmsParams;
  }

  private void validateInput(
      @Nonnull final com.linkedin.module.DataHubPageModuleType type,
      @Nonnull final DataHubPageModuleParams params) {
    // check if we provide the correct params given the type of module we're creating
    if (type.equals(com.linkedin.module.DataHubPageModuleType.RICH_TEXT)) {
      if (params.getRichTextParams() == null) {
        throw new IllegalArgumentException("Did not provide rich text params for rich text module");
      }
    } else if (type.equals(com.linkedin.module.DataHubPageModuleType.LINK)) {
      if (params.getLinkParams() == null) {
        throw new IllegalArgumentException("Did not provide link params for link module");
      }
    } else if (type.equals(com.linkedin.module.DataHubPageModuleType.ASSET_COLLECTION)) {
      if (params.getAssetCollectionParams() == null) {
        throw new IllegalArgumentException(
            "Did not provide asset collection params for asset collection module");
      }
    } else if (type.equals(com.linkedin.module.DataHubPageModuleType.HIERARCHY)) {
      if (params.getHierarchyViewParams() == null) {
        throw new IllegalArgumentException(
            "Did not provide hierarchy view params for hierarchy view module");
      }
    } else {
      // TODO: add more blocks to this check as we support creating more types of modules to this
      // resolver
      // If someone tries to create one of the default modules this error will be thrown
      throw new IllegalArgumentException("Attempted to create an unsupported module type.");
    }
  }
}
