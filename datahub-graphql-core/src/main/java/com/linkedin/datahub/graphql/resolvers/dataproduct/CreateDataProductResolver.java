package com.linkedin.datahub.graphql.resolvers.dataproduct;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.CreateDataProductInput;
import com.linkedin.datahub.graphql.generated.DataProduct;
import com.linkedin.datahub.graphql.generated.OwnerEntityType;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.OwnerUtils;
import com.linkedin.datahub.graphql.types.dataproduct.mappers.DataProductMapper;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.service.DataProductService;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

@Slf4j
@RequiredArgsConstructor
public class CreateDataProductResolver implements DataFetcher<CompletableFuture<DataProduct>> {

  private static final Set<String> REQUIRED_ASPECTS =
      Set.of(com.linkedin.metadata.Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME);

  private final DataProductService _dataProductService;
  private final EntityService _entityService;

  @Override
  public CompletableFuture<DataProduct> get(final DataFetchingEnvironment environment)
      throws Exception {

    final QueryContext context = environment.getContext();
    final CreateDataProductInput input =
        bindArgument(environment.getArgument("input"), CreateDataProductInput.class);
    final Urn domainUrn =
        StringUtils.isBlank(input.getDomainUrn()) ? null : UrnUtils.getUrn(input.getDomainUrn());

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          if (StringUtils.isBlank(input.getProperties().getName())) {
            throw new IllegalArgumentException("Data Product name must not be blank");
          }
          if (domainUrn != null) {
            // The privilege check below accepts EDIT_ENTITY on whatever URN it is given, and the
            // dataProductProperties write is committed before setDomain rejects a non-domain URN,
            // which would leave a product with no domain and no owner.
            if (!Constants.DOMAIN_ENTITY_NAME.equals(domainUrn.getEntityType())) {
              throw new IllegalArgumentException("The provided domainUrn is not a Domain");
            }
            if (!_dataProductService.verifyEntityExists(context.getOperationContext(), domainUrn)) {
              throw new IllegalArgumentException("The Domain provided dos not exist");
            }
            if (!DataProductAuthorizationUtils.isAuthorizedToManageDataProducts(
                context, domainUrn)) {
              throw new AuthorizationException(
                  "Unauthorized to perform this action. Please contact your DataHub administrator.");
            }
          } else if (!DataProductAuthorizationUtils.isAuthorizedToCreateDataProductWithoutDomain(
              context)) {
            throw new AuthorizationException(
                "Unauthorized to perform this action. Please contact your DataHub administrator.");
          }

          try {
            final Urn parentDataProductUrn =
                input.getProperties().getParentDataProduct() != null
                    ? UrnUtils.getUrn(input.getProperties().getParentDataProduct())
                    : null;
            if (parentDataProductUrn != null) {
              if (!parentDataProductUrn
                  .getEntityType()
                  .equals(Constants.DATA_PRODUCT_ENTITY_NAME)) {
                throw new IllegalArgumentException("Parent entity is not a data product.");
              }
              if (!_dataProductService.verifyEntityExists(
                  context.getOperationContext(), parentDataProductUrn)) {
                throw new IllegalArgumentException("Parent Data Product does not exist");
              }
            }

            final Urn dataProductUrn =
                _dataProductService.createDataProduct(
                    context.getOperationContext(),
                    input.getId(),
                    input.getProperties().getName(),
                    input.getProperties().getDescription(),
                    parentDataProductUrn);
            if (domainUrn != null) {
              _dataProductService.setDomain(
                  context.getOperationContext(), dataProductUrn, domainUrn);
            }
            OwnerUtils.addCreatorAsOwner(
                context, dataProductUrn.toString(), OwnerEntityType.CORP_USER, _entityService);
            return DataProductMapper.map(
                context,
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    WrittenEntity.withoutAspects(dataProductUrn),
                    REQUIRED_ASPECTS,
                    REQUIRED_ASPECTS,
                    _dataProductService::getDataProductEntityResponse));
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to create a new DataProduct from input %s", input), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}
