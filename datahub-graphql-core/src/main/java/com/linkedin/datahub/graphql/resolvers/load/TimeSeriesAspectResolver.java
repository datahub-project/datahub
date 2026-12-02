package com.linkedin.datahub.graphql.resolvers.load;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.*;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.FilterInput;
import com.linkedin.datahub.graphql.generated.TimeSeriesAspect;
import com.linkedin.datahub.graphql.resolvers.ResolverUtils;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.EnvelopedAspect;
import com.linkedin.metadata.authorization.TimeseriesAuthUtil;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.r2.RemoteInvocationException;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.dataloader.DataLoader;

/**
 * Generic GraphQL resolver responsible for resolving a list of TimeSeries Aspect Types. The purpose
 * of this class is to consolidate the logic of calling the remote GMS "getTimeSeriesAspectValues"
 * API to a single place.
 *
 * <p>It is expected that the query takes as input an optional startTimeMillis, endTimeMillis, and
 * limit arguments used for filtering the specific TimeSeries Aspects to be fetched.
 *
 * <p>On creation of a TimeSeriesAspectResolver, it is expected that a mapper capable of mapping a
 * generic {@link EnvelopedAspect} to a GraphQL {@link TimeSeriesAspect} is provided. This wil be
 * invoked for each {@link EnvelopedAspect} received from the GMS getTimeSeriesAspectValues API.
 */
@Slf4j
public class TimeSeriesAspectResolver
    implements DataFetcher<CompletableFuture<List<TimeSeriesAspect>>> {

  private final EntityClient _client;
  private final String _entityName;
  private final String _aspectName;
  private final BiFunction<QueryContext, EnvelopedAspect, TimeSeriesAspect> _aspectMapper;
  private final SortCriterion _sort;
  private final boolean _batchLoadEnabled;

  public TimeSeriesAspectResolver(
      final EntityClient client,
      final String entityName,
      final String aspectName,
      final BiFunction<QueryContext, EnvelopedAspect, TimeSeriesAspect> aspectMapper) {
    this(client, entityName, aspectName, aspectMapper, null, true);
  }

  public TimeSeriesAspectResolver(
      final EntityClient client,
      final String entityName,
      final String aspectName,
      final BiFunction<QueryContext, EnvelopedAspect, TimeSeriesAspect> aspectMapper,
      final SortCriterion sort) {
    this(client, entityName, aspectName, aspectMapper, sort, true);
  }

  public TimeSeriesAspectResolver(
      final EntityClient client,
      final String entityName,
      final String aspectName,
      final BiFunction<QueryContext, EnvelopedAspect, TimeSeriesAspect> aspectMapper,
      final SortCriterion sort,
      final boolean batchLoadEnabled) {
    _client = client;
    _entityName = entityName;
    _aspectName = aspectName;
    _aspectMapper = aspectMapper;
    _sort = sort;
    _batchLoadEnabled = batchLoadEnabled;
  }

  /** Check whether the actor is authorized to fetch the timeseries aspect given the resource urn */
  private boolean isAuthorized(QueryContext context, String urn) {
    return TimeseriesAuthUtil.canViewAspect(
        context.getOperationContext(), UrnUtils.getUrn(urn), _entityName, _aspectName);
  }

  @Override
  public CompletableFuture<List<TimeSeriesAspect>> get(DataFetchingEnvironment environment) {
    final QueryContext context = environment.getContext();
    final String sourceUrn = ((Entity) environment.getSource()).getUrn();

    // A dataset snapshot has no timeseries of its own: it reads its HEAD's series as of the time
    // the snapshot was taken.
    final Optional<SnapshotView> snapshotView = snapshotView(context, sourceUrn);
    final String urn = snapshotView.map(v -> v.headUrn().toString()).orElse(sourceUrn);

    // Auth is checked eagerly per-URN before DataLoader dispatch. Unauthorized URNs never
    // submit a key to the loader, so they cannot receive or leak data from authorized URNs
    // that are batched in the same request.
    if (!isAuthorized(context, urn)) {
      return CompletableFuture.completedFuture(Collections.emptyList());
    }

    final Long requestedStartTimeMillis = environment.getArgumentOrDefault("startTimeMillis", null);
    final Long requestedEndTimeMillis = environment.getArgumentOrDefault("endTimeMillis", null);
    final Long maybeEndTimeMillis =
        snapshotView
            .map(
                v ->
                    requestedEndTimeMillis == null
                        ? v.snapshotTimeMillis()
                        : Math.min(requestedEndTimeMillis, v.snapshotTimeMillis()))
            .orElse(requestedEndTimeMillis);
    // A start after the snapshot would invert the range; clamp it like the end.
    final Long maybeStartTimeMillis =
        snapshotView
            .map(
                v ->
                    requestedStartTimeMillis == null
                        ? null
                        : (Long) Math.min(requestedStartTimeMillis, v.snapshotTimeMillis()))
            .orElse(requestedStartTimeMillis);
    final Integer maybeLimit = environment.getArgumentOrDefault("limit", null);
    final FilterInput maybeFilters =
        environment.getArgument("filter") != null
            ? bindArgument(environment.getArgument("filter"), FilterInput.class)
            : null;
    final Filter maybeFilter = buildFilters(maybeFilters);

    final DataLoader<TimeseriesAspectBatchLoader.Key, List<EnvelopedAspect>> loader =
        _batchLoadEnabled
            ? environment
                .getDataLoaderRegistry()
                .getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME)
            : null;

    if (loader != null) {
      final TimeseriesAspectBatchLoader.Key key =
          new TimeseriesAspectBatchLoader.Key(
              urn,
              _entityName,
              _aspectName,
              maybeStartTimeMillis,
              maybeEndTimeMillis,
              maybeLimit,
              maybeFilter,
              _sort);
      return loader
          .load(key)
          .thenApply(
              aspects ->
                  aspects.stream()
                      .map(a -> _aspectMapper.apply(context, a))
                      .collect(Collectors.toList()));
    }

    // Fallback: direct single-URN call when no DataLoader is registered.
    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            return _client
                .getTimeseriesAspectValues(
                    context.getOperationContext(),
                    urn,
                    _entityName,
                    _aspectName,
                    maybeStartTimeMillis,
                    maybeEndTimeMillis,
                    maybeLimit,
                    maybeFilter,
                    _sort)
                .stream()
                .map(a -> _aspectMapper.apply(context, a))
                .collect(Collectors.toList());
          } catch (RemoteInvocationException e) {
            throw new RuntimeException("Failed to retrieve aspects from GMS", e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private record SnapshotView(Urn headUrn, long snapshotTimeMillis) {}

  private Optional<SnapshotView> snapshotView(QueryContext context, String urnString) {
    if (!Constants.DATASET_ENTITY_NAME.equals(_entityName) || !urnString.contains("~")) {
      return Optional.empty();
    }
    final Urn urn = UrnUtils.getUrn(urnString);
    try {
      final Optional<Urn> head = VersionSnapshotMarkers.headOf(context.getOperationContext(), urn);
      if (head.isEmpty()) {
        return Optional.empty();
      }
      final var response =
          _client.getV2(
              context.getOperationContext(),
              urn.getEntityType(),
              urn,
              ImmutableSet.of(Constants.VERSION_PROPERTIES_ASPECT_NAME));
      if (response == null
          || !response.getAspects().containsKey(Constants.VERSION_PROPERTIES_ASPECT_NAME)) {
        return Optional.empty();
      }
      final VersionProperties props =
          new VersionProperties(
              response
                  .getAspects()
                  .get(Constants.VERSION_PROPERTIES_ASPECT_NAME)
                  .getValue()
                  .data());
      if (props.getMetadataCreatedTimestamp() == null) {
        return Optional.empty();
      }
      return Optional.of(
          new SnapshotView(head.get(), props.getMetadataCreatedTimestamp().getTime()));
    } catch (Exception e) {
      // Falling back to the snapshot's own series would silently report "no profiles" for a
      // snapshot that has them, so the failure is surfaced instead.
      throw new RuntimeException("Failed to resolve the snapshot view of " + urn, e);
    }
  }

  private Filter buildFilters(@Nullable FilterInput maybeFilters) {
    if (maybeFilters == null) {
      return null;
    }
    return new Filter()
        .setOr(
            new ConjunctiveCriterionArray(
                new ConjunctiveCriterion()
                    .setAnd(
                        new CriterionArray(
                            maybeFilters.getAnd().stream()
                                .map(ResolverUtils::criterionFromFilter)
                                .collect(Collectors.toList())))));
  }
}
