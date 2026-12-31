package com.linkedin.metadata.resources.entity;

import static com.linkedin.metadata.authorization.ApiGroup.ENTITY;
import static com.linkedin.metadata.authorization.ApiGroup.TIMESERIES;
import static com.linkedin.metadata.authorization.ApiOperation.MANAGE;
import static com.linkedin.metadata.authorization.ApiOperation.READ;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;
import static com.linkedin.metadata.service.RollbackService.ROLLBACK_FAILED_STATUS;
import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;


import com.codahale.metrics.MetricRegistry;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authentication.AuthenticationException;
import com.datahub.authorization.AuthUtil;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.aspect.VersionedAspect;
import com.linkedin.metadata.authorization.EntityAspectAuthorizationUtils;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.authorization.SensitiveAspectAuthUtil;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.resources.restli.RestliUtils;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.run.AspectRowSummaryArray;
import com.linkedin.metadata.run.IngestionRunSummary;
import com.linkedin.metadata.run.IngestionRunSummaryArray;
import com.linkedin.metadata.run.RollbackResponse;
import com.linkedin.metadata.service.RollbackNotHandedOffException;
import com.linkedin.metadata.service.RollbackService;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import com.linkedin.parseq.Task;
import com.linkedin.restli.common.HttpStatus;
import com.linkedin.restli.server.RestLiServiceException;
import com.linkedin.restli.server.annotations.Action;
import com.linkedin.restli.server.annotations.ActionParam;
import com.linkedin.restli.server.annotations.Optional;
import com.linkedin.restli.server.annotations.RestLiCollection;
import com.linkedin.restli.server.resources.CollectionResourceTaskTemplate;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.usage.UsageOperation;
import io.datahubproject.metadata.context.RequestContext;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.inject.Inject;
import javax.inject.Named;
import lombok.extern.slf4j.Slf4j;

/** resource for showing information and rolling back runs */
@Slf4j
@RestLiCollection(name = "runs", namespace = "com.linkedin.entity")
public class BatchIngestionRunResource
    extends CollectionResourceTaskTemplate<String, VersionedAspect> {

  private static final Integer DEFAULT_OFFSET = 0;
  private static final Integer DEFAULT_PAGE_SIZE = 100;
  private static final boolean DEFAULT_INCLUDE_SOFT_DELETED = false;
  private static final boolean DEFAULT_HARD_DELETE = false;

  @Inject
  @Named("systemMetadataService")
  private SystemMetadataService systemMetadataService;

  @Inject
  @Named("entityService")
  private EntityService<?> entityService;

  @Inject
  @Named("rollbackService")
  private RollbackService rollbackService;

    @Inject
    @Named("authorizerChain")
    private Authorizer authorizer;

    @Inject
    @Named("systemOperationContext")
    private OperationContext systemOperationContext;

  /** Rolls back an ingestion run */
  @Action(name = "rollback")
  @Nonnull
  @WithSpan
  public Task<RollbackResponse> rollback(
      @ActionParam("runId") @Nonnull String runId,
      @ActionParam("dryRun") @Optional Boolean dryRun,
      @Deprecated @ActionParam("hardDelete") @Optional Boolean hardDelete,
      @ActionParam("safe") @Optional Boolean safe)
      throws Exception {

      Authentication auth = AuthenticationContext.getAuthentication();
      final OperationContext opContext = RestliUtils.asSession(
              systemOperationContext, RequestContext.builder().buildRestli(auth.getActor().toUrnStr(), getContext(), "rollback", List.of()).withUsageOperation(UsageOperation.OTHER_OPERATIONS), authorizer, auth, true);


      if (!AuthUtil.isAPIAuthorizedEntityType(
                opContext,
                MANAGE,
                INGESTION_SOURCE_ENTITY_NAME)) {
            throw new RestLiServiceException(
                    HttpStatus.S_403_FORBIDDEN, "User is unauthorized to update entity");
        }

    log.info("ROLLBACK RUN runId: {} dry run: {}", runId, dryRun);

    boolean doHardDelete =
        safe != null ? !safe : hardDelete != null ? hardDelete : DEFAULT_HARD_DELETE;

    if (safe != null && hardDelete != null) {
      log.warn(
          "Both Safe & hardDelete flags were defined, honouring safe flag as hardDelete is deprecated");
    }
    try {
      return RestliUtils.toTask(opContext,
          () -> {

              try {
                  return rollbackService.rollbackIngestion(opContext, runId, dryRun, doHardDelete, authorizer);
              } catch (AuthenticationException authException) {
                  throw new RestLiServiceException(
                          HttpStatus.S_403_FORBIDDEN, authException.getMessage());
              }
          },
          MetricRegistry.name(this.getClass(), "rollback"));
    } catch (Exception e) {
      if (isNotHandedOff(e)) {
        // Nothing started (e.g. this run is already rolling back): keep its status, and answer
        // 409 so clients do not resend as they do on a 500.
        throw new RestLiServiceException(HttpStatus.S_409_CONFLICT, e.getMessage(), e);
      }
      if (!Boolean.TRUE.equals(dryRun)) {
        // A dry run rolls nothing back, so a failure there must not mark the run failed.
        rollbackService.updateExecutionRequestStatus(opContext, runId, ROLLBACK_FAILED_STATUS);
      }
      throw new RuntimeException(
          String.format("There was an issue rolling back ingestion run with runId %s", runId), e);
    }
  }

  private static boolean isNotHandedOff(@Nonnull final Throwable throwable) {
    for (Throwable t = throwable; t != null; t = t.getCause()) {
      if (t instanceof RollbackNotHandedOffException) {
        return true;
      }
    }
    return false;
  }

  /** Retrieves the ingestion run summaries. */
  @Action(name = "list")
  @Nonnull
  @WithSpan
  public Task<IngestionRunSummaryArray> list(
      @ActionParam("pageOffset") @Optional @Nullable Integer pageOffset,
      @ActionParam("pageSize") @Optional @Nullable Integer pageSize,
      @ActionParam("includeSoft") @Optional @Nullable Boolean includeSoft) {
    log.info("LIST RUNS offset: {} size: {}", pageOffset, pageSize);

    Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext =
        RestliUtils.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildRestli(auth.getActor().toUrnStr(), getContext(), "list", List.of())
                .withUsageOperation(UsageOperation.OTHER_READ),
            authorizer,
            auth,
            true);

    if (!AuthUtil.isAPIAuthorized(opContext, ENTITY, READ)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity");
    }

    return RestliUtils.toTask(
        opContext,
        () -> {
          List<IngestionRunSummary> summaries =
              systemMetadataService.listRuns(
                  opContext,
                  pageOffset != null ? pageOffset : DEFAULT_OFFSET,
                  pageSize != null ? pageSize : DEFAULT_PAGE_SIZE,
                  includeSoft != null ? includeSoft : DEFAULT_INCLUDE_SOFT_DELETED);

          return new IngestionRunSummaryArray(summaries);
        },
        MetricRegistry.name(this.getClass(), "list"));
  }

  @Action(name = "describe")
  @Nonnull
  @WithSpan
  public Task<AspectRowSummaryArray> describe(
      @ActionParam("runId") @Nonnull String runId,
      @ActionParam("start") Integer start,
      @ActionParam("count") Integer count,
      @ActionParam("includeSoft") @Optional @Nullable Boolean includeSoft,
      @ActionParam("includeAspect") @Optional @Nullable Boolean includeAspect) {
    log.info("DESCRIBE RUN runId: {}, start: {}, count: {}", runId, start, count);

    final Authentication auth = AuthenticationContext.getAuthentication();
    final OperationContext opContext =
        RestliUtils.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildRestli(
                    auth.getActor().toUrnStr(), getContext(), "describe", List.of())
                .withUsageOperation(UsageOperation.OTHER_READ),
            authorizer,
            auth,
            true);

    if (!AuthUtil.isAPIAuthorized(opContext, ENTITY, READ)) {
      throw new RestLiServiceException(
          HttpStatus.S_403_FORBIDDEN, "User is unauthorized to get entity");
    }

    return RestliUtils.toTask(
        opContext,
        () -> {
          List<AspectRowSummary> summaries =
              filterAuthorizedSummaries(
                  opContext,
                  systemMetadataService.findByRunId(
                      opContext, runId, includeSoft != null && includeSoft, start, count));

          if (includeAspect != null && includeAspect) {
            summaries.forEach(
                summary -> {
                  Urn urn = UrnUtils.getUrn(summary.getUrn());
                  try {
                    EnvelopedAspect aspect =
                        entityService.getLatestEnvelopedAspect(
                            opContext, urn.getEntityType(), urn, summary.getAspectName());
                    if (aspect == null) {
                      log.error("Aspect for summary {} not found", summary);
                    } else {
                      summary.setAspect(aspect.getValue());
                    }
                  } catch (Exception e) {
                    log.error("Error while fetching aspect for summary {}", summary, e);
                  }
                });
          }
          return new AspectRowSummaryArray(summaries);
        },
        MetricRegistry.name(this.getClass(), "describe"));
  }

  private List<AspectRowSummary> filterAuthorizedSummaries(
      @Nonnull OperationContext opContext, @Nonnull List<AspectRowSummary> summaries) {
    if (summaries.isEmpty()) {
      return summaries;
    }

    final List<Urn> parsedUrns = new ArrayList<>(summaries.size());
    final Set<Urn> queryUrns = new HashSet<>();
    final Map<String, Set<Urn>> otherUrnsByType = new HashMap<>();
    int invalidUrnCount = 0;
    Exception firstInvalidUrnError = null;

    for (AspectRowSummary summary : summaries) {
      try {
        final Urn urn = UrnUtils.getUrn(summary.getUrn());
        parsedUrns.add(urn);
        if (EntityAspectAuthorizationUtils.isQueryEntity(urn)) {
          queryUrns.add(urn);
        } else {
          otherUrnsByType.computeIfAbsent(urn.getEntityType(), k -> new HashSet<>()).add(urn);
        }
      } catch (Exception e) {
        parsedUrns.add(null);
        invalidUrnCount++;
        if (firstInvalidUrnError == null) {
          firstInvalidUrnError = e;
        }
      }
    }

    int authErrorCount = 0;
    Exception firstAuthError = null;

    Set<Urn> readableQueries = Set.of();
    if (!queryUrns.isEmpty()) {
      try {
        readableQueries =
            EntityAuthorizationUtils.filterAPIAuthorizedQueryUrns(opContext, queryUrns);
      } catch (Exception e) {
        authErrorCount += queryUrns.size();
        firstAuthError = e;
      }
    }

    final Set<Urn> readableOtherUrns = new HashSet<>();
    for (Set<Urn> urnsForType : otherUrnsByType.values()) {
      boolean batchAllowed = false;
      try {
        batchAllowed =
            EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(opContext, READ, urnsForType);
      } catch (Exception e) {
        if (urnsForType.size() == 1) {
          authErrorCount++;
          if (firstAuthError == null) {
            firstAuthError = e;
          }
        }
      }
      if (batchAllowed) {
        readableOtherUrns.addAll(urnsForType);
      } else if (urnsForType.size() > 1) {
        for (Urn urn : urnsForType) {
          try {
            if (EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
                opContext, READ, List.of(urn))) {
              readableOtherUrns.add(urn);
            }
          } catch (Exception e) {
            authErrorCount++;
            if (firstAuthError == null) {
              firstAuthError = e;
            }
          }
        }
      }
    }

    final List<AspectRowSummary> authorized = new ArrayList<>(summaries.size());
    for (int i = 0; i < summaries.size(); i++) {
      final Urn urn = parsedUrns.get(i);
      if (urn == null) {
        continue;
      }
      final AspectRowSummary summary = summaries.get(i);
      try {
        final boolean entityReadable =
            EntityAspectAuthorizationUtils.isQueryEntity(urn)
                ? readableQueries.contains(urn)
                : readableOtherUrns.contains(urn);
        if (entityReadable
            && !EntityAuthorizationUtils.isQuerySqlAspectRestricted(
                opContext, urn, summary.getAspectName())
            && SensitiveAspectAuthUtil.canReadAspect(opContext, urn, summary.getAspectName())) {
          authorized.add(summary);
        }
      } catch (Exception e) {
        authErrorCount++;
        if (firstAuthError == null) {
          firstAuthError = e;
        }
      }
    }

    if (invalidUrnCount > 0) {
      log.error(
          "Dropped {} run summary row(s) with invalid URNs",
          invalidUrnCount,
          firstInvalidUrnError);
    }
    if (authErrorCount > 0) {
      log.error(
          "Dropped {} run summary row(s) due to authorization errors",
          authErrorCount,
          firstAuthError);
    }
    return authorized;
  }
}
