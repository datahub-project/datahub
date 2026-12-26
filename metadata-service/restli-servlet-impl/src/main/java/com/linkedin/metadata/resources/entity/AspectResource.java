package com.linkedin.metadata.resources.entity;

import static com.datahub.authorization.AuthUtil.isAPIAuthorized;
import static com.datahub.authorization.AuthUtil.isAPIOperationsAuthorized;
import static com.linkedin.metadata.Constants.RESTLI_SUCCESS;
import static com.linkedin.metadata.authorization.ApiGroup.COUNTS;
import static com.linkedin.metadata.authorization.ApiOperation.READ;
import static com.linkedin.metadata.resources.operations.OperationsResource.*;
import static com.linkedin.metadata.resources.restli.RestliConstants.*;
import static com.linkedin.metadata.authorization.EntityAuthorizationUtils.isAPIAuthorizedEntityUrns;
import static com.linkedin.metadata.authorization.EntityAuthorizationUtils.isAPIAuthorizedIngest;

import com.codahale.metrics.MetricRegistry;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.google.common.annotations.VisibleForTesting;
import com.linkedin.aspect.GetTimeseriesAspectValuesResponse;
import com.linkedin.aspect.IngestProposalBatchResponse;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EntityResponseArray;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.aspect.EnvelopedAspect;
import com.linkedin.metadata.aspect.EnvelopedAspectArray;
import com.linkedin.metadata.aspect.VersionedAspect;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.authorization.SensitiveAspectAuthUtil;
import com.linkedin.metadata.authorization.TimeseriesAuthUtil;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.PersistedAspects;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.resources.operations.Utils;
import com.linkedin.metadata.resources.restli.RestliUtils;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.parseq.Task;
import com.linkedin.restli.common.HttpStatus;
import com.linkedin.restli.internal.server.methods.AnyRecord;
import com.linkedin.restli.server.RestLiServiceException;
import com.linkedin.restli.server.annotations.Action;
import com.linkedin.restli.server.annotations.ActionParam;
import com.linkedin.restli.server.annotations.Optional;
import com.linkedin.restli.server.annotations.QueryParam;
import com.linkedin.restli.server.annotations.RestLiCollection;
import com.linkedin.restli.server.annotations.RestMethod;
import com.linkedin.restli.server.resources.CollectionResourceTaskTemplate;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.usage.UsageOperation;
import io.datahubproject.metadata.context.RequestContext;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.inject.Named;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/** Single unified resource for fetching, updating, searching, & browsing DataHub entities */
@Slf4j
@RestLiCollection(name = "aspects", namespace = "com.linkedin.entity")
public class AspectResource extends CollectionResourceTaskTemplate<String, VersionedAspect> {

  private static final String ACTION_GET_TIMESERIES_ASPECT = "getTimeseriesAspectValues";
  private static final String ACTION_INGEST_PROPOSAL = "ingestProposal";
  private static final String ACTION_INGEST_PROPOSAL_BATCH = "ingestProposalBatch";
  private static final String ACTION_INGEST_PROPOSAL_BATCH_RETURNING_WRITTEN =
      "ingestProposalBatchReturningWritten";
  private static final String ACTION_GET_COUNT = "getCount";
  private static final String PARAM_ENTITY = "entity";
  private static final String PARAM_ASPECT = "aspect";
  private static final String PARAM_PROPOSAL = "proposal";
  private static final String PARAM_PROPOSALS = "proposals";
  private static final String PARAM_START_TIME_MILLIS = "startTimeMillis";
  private static final String PARAM_END_TIME_MILLIS = "endTimeMillis";
  private static final String PARAM_LATEST_VALUE = "latestValue";
  private static final String PARAM_ASYNC = "async";

  private static final String ASYNC_INGEST_DEFAULT_NAME = "ASYNC_INGEST_DEFAULT";
  private static final String UNSET = "unset";

  private final Clock _clock = Clock.systemUTC();

  private static final int MAX_LOG_WIDTH = 512;

  @Inject
  @Named("entityService")
  private EntityService<?> _entityService;

  @VisibleForTesting
  void setEntityService(EntityService<?> entityService) {
    _entityService = entityService;
  }

  @Inject
  @Named("entitySearchService")
  private EntitySearchService entitySearchService;

  @Inject
  @Named("timeseriesAspectService")
  private TimeseriesAspectService timeseriesAspectService;

    @Inject
    @Named("systemOperationContext")
    private OperationContext systemOperationContext;

  @Inject
  @Named("authorizerChain")
  private Authorizer _authorizer;

  @VisibleForTesting
  void setAuthorizer(Authorizer authorizer) {
    _authorizer = authorizer;
  }

  @VisibleForTesting
  void setSystemOperationContext(OperationContext systemOperationContext) {
      this.systemOperationContext = systemOperationContext;
  }

  @VisibleForTesting
  void setEntitySearchService(EntitySearchService entitySearchService) {
    this.entitySearchService = entitySearchService;
  }

  @VisibleForTesting
  void setTimeseriesAspectService(TimeseriesAspectService timeseriesAspectService) {
    this.timeseriesAspectService = timeseriesAspectService;
  }

  /**
   * Retrieves the value for an entity that is made up of latest versions of specified aspects.
   * TODO: Get rid of this and migrate to getAspect.
   */
  @RestMethod.Get
  @Nonnull
  @WithSpan
  public Task<AnyRecord> get(
      @Nonnull String urnStr,
      @QueryParam("aspect") @Optional @Nullable String aspectName,
      @QueryParam("version") @Optional @Nullable Long version)
      throws URISyntaxException {
    log.debug("GET ASPECT urn: {} aspect: {} version: {}", urnStr, aspectName, version);
    final Urn urn = Urn.createFromString(urnStr);
    final Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    "get", urn.getEntityType()).withUsageOperation(UsageOperation.METADATA_READ), _authorizer, auth, true);
    return RestliUtils.toTask(opContext,
        () -> {
            if (!isAPIAuthorizedEntityUrns(
                  opContext,
                  READ,
                  List.of(urn))) {
            throw new RestLiServiceException(
                HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get aspect for " + urn);
          }
          if (!SensitiveAspectAuthUtil.canReadAspect(opContext, urn, aspectName)) {
            throw new RestLiServiceException(
                HttpStatus.S_403_FORBIDDEN,
                "User is unauthorized to get aspect " + aspectName + " for " + urn);
          }

          final VersionedAspect aspect =
              _entityService.getVersionedAspect(opContext, urn, aspectName, version);
          if (aspect == null) {
              throw RestliUtils.nonExceptionResourceNotFound();
          }
          if (aspectName != null
              && EntityAuthorizationUtils.isQuerySqlAspectRestricted(opContext, urn, aspectName)) {
            throw RestliUtils.nonExceptionResourceNotFound();
          }
          return new AnyRecord(aspect.data());
        },
        MetricRegistry.name(this.getClass(), "get"));
  }

  @Action(name = ACTION_GET_TIMESERIES_ASPECT)
  @Nonnull
  @WithSpan
  public Task<GetTimeseriesAspectValuesResponse> getTimeseriesAspectValues(
      @ActionParam(PARAM_URN) @Nonnull String urnStr,
      @ActionParam(PARAM_ENTITY) @Nonnull String entityName,
      @ActionParam(PARAM_ASPECT) @Nonnull String aspectName,
      @ActionParam(PARAM_START_TIME_MILLIS) @Optional @Nullable Long startTimeMillis,
      @ActionParam(PARAM_END_TIME_MILLIS) @Optional @Nullable Long endTimeMillis,
      @ActionParam(PARAM_LIMIT) @Optional @Nullable Integer limit,
      @ActionParam(PARAM_LATEST_VALUE) @Optional("false")
          boolean latestValue, // This field is deprecated.
      @ActionParam(PARAM_FILTER) @Optional @Nullable Filter filter,
      @ActionParam(PARAM_SORT) @Optional @Nullable SortCriterion sort)
      throws URISyntaxException {
    log.debug(
        "Get Timeseries Aspect values for aspect {} for entity {} with startTimeMillis {}, endTimeMillis {} and limit {}.",
        aspectName,
        entityName,
        startTimeMillis,
        endTimeMillis,
        limit);
    final Urn urn = Urn.createFromString(urnStr);
    final Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(),
                    ACTION_GET_TIMESERIES_ASPECT, urn.getEntityType()).withUsageOperation(UsageOperation.METADATA_QUERY), _authorizer, auth, true);
    return RestliUtils.toTask(opContext,
        () -> {
            if (!TimeseriesAuthUtil.canReadAspect(opContext, urn, entityName, aspectName)) {
            throw new RestLiServiceException(
                HttpStatus.S_403_FORBIDDEN,
                "User is unauthorized to get timeseries aspect for " + urn);
          }

            GetTimeseriesAspectValuesResponse response = new GetTimeseriesAspectValuesResponse();
          response.setEntityName(entityName);
          response.setAspectName(aspectName);
          if (startTimeMillis != null) {
            response.setStartTimeMillis(startTimeMillis);
          }
          if (endTimeMillis != null) {
            response.setEndTimeMillis(endTimeMillis);
          }
          if (latestValue) {
            response.setLimit(1);
          } else if (limit != null) {
            // The response field is a long, so an omitted limit would be unboxed into
            // setLimit(long) and fail the request with an NPE. Omitting it means the server default.
            response.setLimit(limit);
          }
          List<EnvelopedAspect> values =
              timeseriesAspectService.getAspectValues(opContext,
                  urn,
                  entityName,
                  aspectName,
                  startTimeMillis,
                  endTimeMillis,
                  limit,
                  filter,
                  sort);
          values.forEach(
              value ->
                  EntityAuthorizationUtils.stripTopSqlQueriesFromEnvelopedAspect(
                      opContext, urn, aspectName, value));
          response.setValues(new EnvelopedAspectArray(values));
          return response;
        },
        MetricRegistry.name(this.getClass(), "getTimeseriesAspectValues"));
  }

  @Action(name = ACTION_INGEST_PROPOSAL)
  @Nonnull
  @WithSpan
  public Task<String> ingestProposal(
      @ActionParam(PARAM_PROPOSAL) @Nonnull MetadataChangeProposal metadataChangeProposal,
      @ActionParam(PARAM_ASYNC) @Optional(UNSET) String async)
      throws URISyntaxException {
    final boolean asyncBool;
    if (UNSET.equals(async)) {
      asyncBool = Boolean.parseBoolean(System.getenv(ASYNC_INGEST_DEFAULT_NAME));
    } else {
      asyncBool = Boolean.parseBoolean(async);
    }
    return ingestProposals(
        List.of(metadataChangeProposal),
        asyncBool,
        ACTION_INGEST_PROPOSAL,
        (opContext, batch, results) -> skippedOrSuccess(batch));
  }

  @Action(name = ACTION_INGEST_PROPOSAL_BATCH)
    @Nonnull
    @WithSpan
    public Task<String> ingestProposalBatch(
            @ActionParam(PARAM_PROPOSALS) @Nonnull MetadataChangeProposal[] metadataChangeProposals,
            @ActionParam(PARAM_ASYNC) @Optional(UNSET) String async)
            throws URISyntaxException {
        final boolean asyncBool;
        if (UNSET.equals(async)) {
            asyncBool = Boolean.parseBoolean(System.getenv(ASYNC_INGEST_DEFAULT_NAME));
        } else {
            asyncBool = Boolean.parseBoolean(async);
        }

        return ingestProposals(
            Arrays.asList(metadataChangeProposals),
            asyncBool,
            ACTION_INGEST_PROPOSAL,
            (opContext, batch, results) -> skippedOrSuccess(batch));
  }

  /**
   * Ingests the proposals synchronously and returns the aspects this call committed, so the caller
   * does not have to read them back. Authorization and validation are the same as ingestProposalBatch.
   * The response only holds what the caller just proposed, as stored, filtered by the same read
   * checks as entity reads: entity READ, SQL-bearing aspects and sensitive aspects. A PATCH commits
   * the whole stored aspect, not just the fields it changed.
   */
  @Action(name = ACTION_INGEST_PROPOSAL_BATCH_RETURNING_WRITTEN)
  @Nonnull
  @WithSpan
  public Task<IngestProposalBatchResponse> ingestProposalBatchReturningWritten(
      @ActionParam(PARAM_PROPOSALS) @Nonnull MetadataChangeProposal[] metadataChangeProposals)
      throws URISyntaxException {
    return ingestProposals(
        Arrays.asList(metadataChangeProposals),
        false,
        ACTION_INGEST_PROPOSAL_BATCH_RETURNING_WRITTEN,
        (opContext, batch, results) -> {
          final Map<Urn, EntityResponse> written = PersistedAspects.fromIngestResults(results);
          // The write already committed, so an entity the actor may not read is listed empty
          // rather than failing the call.
          written.forEach(
              (urn, response) -> {
                if (!isAPIAuthorizedEntityUrns(opContext, READ, List.of(urn))) {
                  response.setAspects(new EnvelopedAspectMap());
                }
              });
          EntityAuthorizationUtils.completelyRedactUnauthorizedQuerySqlAspects(opContext, written);
          return new IngestProposalBatchResponse()
              .setWritten(
                  new EntityResponseArray(
                      SensitiveAspectAuthUtil.omitUnauthorizedAspects(opContext, written)
                          .values()));
        });
  }


  private <T> Task<T> ingestProposals(
          @Nonnull List<MetadataChangeProposal> metadataChangeProposals,
          boolean asyncBool,
          @Nonnull String actionName,
          @Nonnull IngestResponseBuilder<T> toResponse)
  throws URISyntaxException {
    Authentication authentication = AuthenticationContext.getAuthentication();
    String actorUrnStr = authentication.getActor().toUrnStr();

    Set<String> entityTypes = metadataChangeProposals.stream()
                                                     .map(MetadataChangeProposal::getEntityType)
                                                     .collect(Collectors.toSet());
    final OperationContext opContext = RestliUtils.asSession(
              systemOperationContext, RequestContext.builder().buildRestli(actorUrnStr, getContext(),
                    actionName, entityTypes)
                  .withUsageOperation(UsageOperation.METADATA_INGEST)
                  .withUsageQuantity(metadataChangeProposals.size()), _authorizer, authentication, true);

    // A proposal for an entity type the registry doesn't know (e.g. sent by a client built for a
    // newer version) is a bad request; the authorization checks below would fail on it with a 500.
    for (MetadataChangeProposal mcp : metadataChangeProposals) {
      if (mcp.getEntityType() != null
          && opContext.getEntityRegistry().findEntitySpec(mcp.getEntityType()).isEmpty()) {
        throw new RestLiServiceException(
            HttpStatus.S_400_BAD_REQUEST,
            String.format("Unknown entity type %s", mcp.getEntityType()));
      }
    }

    // Ingest Authorization Checks
    final List<Pair<MetadataChangeProposal, Integer>> exceptions =
        isAPIAuthorizedIngest(opContext, opContext.getEntityRegistry(), metadataChangeProposals)
            .stream().filter(p -> p.getSecond() != HttpStatus.S_200_OK.getCode())
            .collect(Collectors.toList());
    if (!exceptions.isEmpty()) {
        String errorMessages = exceptions.stream()
                 .map(ex -> String.format("HttpStatus: %s Urn: %s", ex.getSecond(), ex.getFirst().getEntityUrn()))
                 .collect(Collectors.joining(", "));
        throw new RestLiServiceException(
                 HttpStatus.S_403_FORBIDDEN, "User " + actorUrnStr + " is unauthorized to modify entity: " + errorMessages);
    }
    final AuditStamp auditStamp =
        new AuditStamp().setTime(_clock.millis()).setActor(Urn.createFromString(actorUrnStr));

    return RestliUtils.toTask(opContext, () -> {
      log.debug("Proposals: {}", metadataChangeProposals);
        // A proposal that cannot be built (e.g. a malformed urn) is left out of the batch; fail the
        // request if that leaves nothing to write, and name the left-out ones otherwise.
        final AspectsBatchImpl batch = AspectsBatchImpl.builder()
                .mcps(metadataChangeProposals, auditStamp, opContext.getRetrieverContext(),
                    opContext.getValidationContext().isAlternateValidation(),
                    opContext.isSystemAuth())
                .build(opContext)
                .throwIfAllRejected();

        batch.getMCPItems().forEach(item ->
            log.debug(
                    "INGEST PROPOSAL content: urn: {}, async: {}, value: {}",
                    item.getUrn(),
                    asyncBool,
                    StringUtils.abbreviate(java.util.Optional.ofNullable(item.getMetadataChangeProposal())
                            .map(MetadataChangeProposal::getAspect)
                            .orElse(new GenericAspect())
                            .getValue().asString(StandardCharsets.UTF_8), MAX_LOG_WIDTH)));

        List<IngestResult> results =
                _entityService.ingestProposal(opContext, batch, asyncBool);

        return toResponse.apply(opContext, batch, results);
      },
        MetricRegistry.name(this.getClass(), "ingestProposal"));
  }

  /** Builds an ingest action's response from the actor's session, the batch and its results. */
  @FunctionalInterface
  private interface IngestResponseBuilder<T> {
    T apply(
        @Nonnull OperationContext opContext,
        @Nonnull AspectsBatchImpl batch,
        @Nonnull List<IngestResult> results);
  }

  // Clients read this value: RestliEntityClient matches the "success" prefix of a batch
  // written without some of its proposals, and the Python emitter parses the JSON list after
  // the colon. Keep the format.
  private static String skippedOrSuccess(@Nonnull AspectsBatchImpl batch) {
    if (!batch.getRejectedProposals().isEmpty()) {
      return String.format("%s; skipped %d invalid proposal(s): %s", RESTLI_SUCCESS,
          batch.getRejectedProposals().size(), batch.rejectedProposalsJson());
    }
    return RESTLI_SUCCESS;
  }

  @Action(name = ACTION_GET_COUNT)
  @Nonnull
  @WithSpan
  public Task<Integer> getCount(
      @ActionParam(PARAM_ASPECT) @Nonnull String aspectName,
      @ActionParam(PARAM_URN_LIKE) @Optional @Nullable String urnLike) {
    final Authentication authentication = AuthenticationContext.getAuthentication();
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(authentication.getActor().toUrnStr(),
                    getContext(), ACTION_GET_COUNT).withUsageOperation(UsageOperation.METADATA_QUERY), _authorizer, authentication, true);
    return RestliUtils.toTask(opContext,
        () -> {
            if (!isAPIAuthorized(
                  opContext,
                  COUNTS, READ)) {
            throw new RestLiServiceException(
                HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get aspect counts.");
          }

            return _entityService.getCountAspect(opContext, aspectName, urnLike);
        },
        MetricRegistry.name(this.getClass(), "getCount"));
  }

  @Action(name = ACTION_RESTORE_INDICES)
  @Nonnull
  @WithSpan
  public Task<String> restoreIndices(
      @ActionParam(PARAM_ASPECT) @Optional @Nonnull String aspectName,
      @ActionParam(PARAM_URN) @Optional @Nullable String urn,
      @ActionParam(PARAM_URN_LIKE) @Optional @Nullable String urnLike,
      @ActionParam("start") @Optional @Nullable Integer start,
      @ActionParam("batchSize") @Optional @Nullable Integer batchSize,
      @ActionParam("limit") @Optional @Nullable Integer limit,
      @ActionParam("gePitEpochMs") @Optional @Nullable Long gePitEpochMs,
      @ActionParam("lePitEpochMs") @Optional @Nullable Long lePitEpochMs,
      @ActionParam("createDefaultAspects") @Optional @Nullable Boolean createDefaultAspects) {
    final Authentication authentication = AuthenticationContext.getAuthentication();
    // Session opContext for privilege check + usage; passed into Utils.restoreIndices (no nested
    // asSession, no silent systemOperationContext).
    final OperationContext opContext = RestliUtils.asSession(
            systemOperationContext, RequestContext.builder().buildRestli(authentication.getActor().toUrnStr(),
                    getContext(), ACTION_RESTORE_INDICES).withUsageOperation(UsageOperation.OTHER_OPERATIONS), _authorizer, authentication, true);
    return RestliUtils.toTask(opContext,
        () -> {
            if (!isAPIOperationsAuthorized(
                    opContext,
                    PoliciesConfig.RESTORE_INDICES_PRIVILEGE)) {
                throw new RestLiServiceException(
                        HttpStatus.S_403_FORBIDDEN, "User is unauthorized to update entities.");
            }
            return Utils.restoreIndices(opContext, getContext(),
              aspectName, urn, urnLike, start, batchSize, limit, gePitEpochMs, lePitEpochMs, _authorizer, _entityService, createDefaultAspects != null ? createDefaultAspects : false);
        },
        MetricRegistry.name(this.getClass(), "restoreIndices"));
  }
}
