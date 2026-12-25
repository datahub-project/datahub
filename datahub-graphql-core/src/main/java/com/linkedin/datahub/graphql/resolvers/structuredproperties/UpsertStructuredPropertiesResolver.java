package com.linkedin.datahub.graphql.resolvers.structuredproperties;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.datahub.authentication.Authentication;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.PropertyValueInput;
import com.linkedin.datahub.graphql.generated.UpsertStructuredPropertiesInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.resolvers.assertion.AssertionUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.StructuredPropertyUtils;
import com.linkedin.datahub.graphql.types.structuredproperty.StructuredPropertiesMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.aspect.patch.builder.StructuredPropertiesPatchBuilder;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

public class UpsertStructuredPropertiesResolver
    implements DataFetcher<
        CompletableFuture<com.linkedin.datahub.graphql.generated.StructuredProperties>> {

  private static final Set<String> STRUCTURED_PROPERTIES_ASPECTS =
      Set.of(STRUCTURED_PROPERTIES_ASPECT_NAME);

  private final EntityClient _entityClient;

  public UpsertStructuredPropertiesResolver(@Nonnull final EntityClient entityClient) {
    _entityClient = Objects.requireNonNull(entityClient, "entityClient must not be null");
  }

  @Override
  public CompletableFuture<com.linkedin.datahub.graphql.generated.StructuredProperties> get(
      final DataFetchingEnvironment environment) throws Exception {
    final QueryContext context = environment.getContext();
    final Authentication authentication = context.getAuthentication();

    final UpsertStructuredPropertiesInput input =
        bindArgument(environment.getArgument("input"), UpsertStructuredPropertiesInput.class);
    final Urn assetUrn = UrnUtils.getUrn(input.getAssetUrn());
    Map<String, List<PropertyValueInput>> updateMap = new HashMap<>();
    // create a map of updates from our input
    input
        .getStructuredPropertyInputParams()
        .forEach(param -> updateMap.put(param.getStructuredPropertyUrn(), param.getValues()));

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            // check authorization first
            final List<Urn> propertyUrns =
                updateMap.keySet().stream().map(UrnUtils::getUrn).collect(Collectors.toList());
            // An assertion is also editable through its assertee, as for the assertion mutations.
            if (!AuthorizationUtils.canEditStructuredProperties(assetUrn, context, propertyUrns)
                && !AssertionUtils.isAuthorizedToEditAssertionViaAssertee(
                    context, assetUrn, _entityClient)) {
              throw new AuthorizationException(
                  String.format(
                      "Not authorized to update properties on the given urn %s", assetUrn));
            }

            final AuditStamp auditStamp =
                AuditStampUtils.createAuditStamp(authentication.getActor().toUrnStr());

            // schemaField entities often don't exist, create it if upserting on a schema field
            if (!assetUrn.getEntityType().equals(SCHEMA_FIELD_ENTITY_NAME)
                && !_entityClient.exists(
                    context.getOperationContext().withReadPreference(ReadPreference.PRIMARY),
                    assetUrn)) {
              throw new RuntimeException(
                  String.format("Asset with provided urn %s does not exist", assetUrn));
            }

            // An empty input names no property. Return the current aspect without writing it back:
            // a rewrite would bump the version and reindex an asset the caller did not change.
            if (propertyUrns.isEmpty()) {
              return StructuredPropertiesMapper.map(
                  context,
                  getStructuredProperties(context.getOperationContext(), assetUrn),
                  assetUrn);
            }

            final MetadataChangeProposal proposal =
                buildPatch(
                    assetUrn,
                    updateMap,
                    getStructuredProperties(context.getOperationContext(), assetUrn),
                    auditStamp);

            final WrittenEntity written =
                WrittenEntity.of(
                    assetUrn,
                    _entityClient.batchIngestProposalsReturningWritten(
                        context.getOperationContext(), List.of(proposal)));

            final EntityResponse response =
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    written,
                    STRUCTURED_PROPERTIES_ASPECTS,
                    STRUCTURED_PROPERTIES_ASPECTS,
                    this::readStructuredProperties);

            return StructuredPropertiesMapper.map(
                context,
                new StructuredProperties(
                    response.getAspects().get(STRUCTURED_PROPERTIES_ASPECT_NAME).getValue().data()),
                assetUrn);
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to perform update against input %s", input), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  /** Sets only the given properties, so that a concurrent write to another one is kept. */
  private static MetadataChangeProposal buildPatch(
      @Nonnull Urn assetUrn,
      @Nonnull Map<String, List<PropertyValueInput>> updates,
      @Nonnull StructuredProperties current,
      @Nonnull AuditStamp auditStamp) {
    final Map<Urn, AuditStamp> createdStamps = new HashMap<>();
    current.getProperties().stream()
        .filter(StructuredPropertyValueAssignment::hasCreated)
        .forEach(entry -> createdStamps.put(entry.getPropertyUrn(), entry.getCreated()));

    final StructuredPropertiesPatchBuilder patchBuilder =
        new StructuredPropertiesPatchBuilder().urn(assetUrn);
    updates.forEach(
        (urn, values) -> {
          final Urn propertyUrn = UrnUtils.getUrn(urn);
          patchBuilder.setPropertyFromUi(
              propertyUrn,
              new PrimitivePropertyValueArray(
                  values.stream()
                      .map(StructuredPropertyUtils::mapPropertyValueInput)
                      .collect(Collectors.toList())),
              createdStamps.getOrDefault(propertyUrn, auditStamp),
              auditStamp);
        });
    return patchBuilder.build();
  }

  private StructuredProperties getStructuredProperties(
      @Nonnull OperationContext opContext, @Nonnull Urn assetUrn) {
    final EntityResponse response =
        readStructuredProperties(opContext.withReadPreference(ReadPreference.PRIMARY), assetUrn);
    if (response != null
        && response.getAspects() != null
        && response.getAspects().containsKey(STRUCTURED_PROPERTIES_ASPECT_NAME)) {
      return new StructuredProperties(
          response.getAspects().get(STRUCTURED_PROPERTIES_ASPECT_NAME).getValue().data());
    }
    return new StructuredProperties().setProperties(new StructuredPropertyValueAssignmentArray());
  }

  private EntityResponse readStructuredProperties(
      @Nonnull OperationContext opContext, @Nonnull Urn assetUrn) {
    try {
      return _entityClient.getV2(
          opContext, assetUrn.getEntityType(), assetUrn, STRUCTURED_PROPERTIES_ASPECTS);
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to fetch structured properties from %s", assetUrn), e);
    }
  }
}
