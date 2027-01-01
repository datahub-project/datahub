package com.linkedin.metadata.entity.cassandra;

import static com.datastax.oss.driver.api.querybuilder.QueryBuilder.*;
import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.entity.cassandra.CassandraAspect.rowToEntityAspect;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.util.exception.ModelConversionException;
import com.datahub.util.exception.RetryLimitReached;
import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.DriverException;
import com.datastax.oss.driver.api.core.cql.ResultSet;
import com.datastax.oss.driver.api.core.cql.Row;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.datastax.oss.driver.api.core.paging.OffsetPager;
import com.datastax.oss.driver.api.core.paging.OffsetPager.Page;
import com.datastax.oss.driver.api.querybuilder.QueryBuilder;
import com.datastax.oss.driver.api.querybuilder.delete.Delete;
import com.datastax.oss.driver.api.querybuilder.insert.Insert;
import com.datastax.oss.driver.api.querybuilder.select.Select;
import com.datastax.oss.driver.api.querybuilder.select.Selector;
import com.datastax.oss.driver.api.querybuilder.term.Term;
import com.datastax.oss.driver.api.querybuilder.update.Update;
import com.datastax.oss.driver.api.querybuilder.update.UpdateWithAssignments;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.SystemAspectValidator;
import com.linkedin.metadata.config.AspectSizeValidationConfiguration;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.AspectMigrationsDao;
import com.linkedin.metadata.entity.AspectWriteDisabledException;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.entity.ListResult;
import com.linkedin.metadata.entity.TransactionContext;
import com.linkedin.metadata.entity.TransactionResult;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PartitionedStream;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.query.ExtraInfo;
import com.linkedin.metadata.query.ExtraInfoArray;
import com.linkedin.metadata.query.ListResultMetadata;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class CassandraAspectDao implements AspectDao, AspectMigrationsDao {

  private final CqlSession _cqlSession;
  private final PrimaryStorageResolver primaryStorageResolver;
  private boolean canWrite = true;
  @Setter private boolean connectionValidated = false;
  @Getter @Nonnull private final List<SystemAspectValidator> systemAspectValidators;
  @Getter @Nullable private final AspectSizeValidationConfiguration validationConfig;

  public CassandraAspectDao(
      @Nonnull final PrimaryStorageResolver primaryStorageResolver,
      @Nonnull List<SystemAspectValidator> systemAspectValidators,
      @Nullable AspectSizeValidationConfiguration validationConfig) {
    this.primaryStorageResolver = primaryStorageResolver;
    this._cqlSession = primaryStorageResolver.resolveCassandraPrimary();
    this.systemAspectValidators = systemAspectValidators;
    this.validationConfig = validationConfig;
  }

  private CqlSession readSession(@Nullable OperationContext opContext, boolean forUpdate) {
    return primaryStorageResolver.resolveCassandra(opContext, forUpdate);
  }

  private boolean validateConnection() {
    if (connectionValidated) {
      return true;
    }
    if (!AspectStorageValidationUtil.checkTableExists(_cqlSession)) {
      log.error("GMS can't find entity aspects table in Cassandra storage layer.");
      canWrite = false;
      return false;
    }
    connectionValidated = true;
    return true;
  }

  @Nullable
  @Override
  public SystemAspect getLatestAspect(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull String aspectName,
      boolean forUpdate) {
    validateConnection();
    return Optional.ofNullable(getAspect(opContext, urn, aspectName, ASPECT_LATEST_VERSION))
        .map(
            a -> {
              // Pre-patch validation if this is for update
              if (forUpdate && systemAspectValidators != null) {
                for (SystemAspectValidator validator : systemAspectValidators) {
                  validator.validatePrePatch(
                      a.getMetadata(), UrnUtils.getUrn(urn), aspectName, opContext);
                }
              }
              return EntityAspect.EntitySystemAspect.builder()
                  .systemAspectValidators(systemAspectValidators)
                  .forUpdate(a, opContext.getEntityRegistry());
            })
        .orElse(null);
  }

  @Override
  public Map<String, Map<String, SystemAspect>> getLatestAspects(
      @Nonnull OperationContext opContext, Map<String, Set<String>> urnAspects, boolean forUpdate) {
    return urnAspects.entrySet().stream()
        .map(
            entry ->
                Map.entry(
                    entry.getKey(),
                    entry.getValue().stream()
                        .map(
                            aspectName -> {
                              SystemAspect aspect =
                                  getLatestAspect(opContext, entry.getKey(), aspectName, forUpdate);
                              return aspect != null ? Map.entry(aspectName, aspect) : null;
                            })
                        .filter(Objects::nonNull)
                        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  @Override
  public long getMaxVersion(
      OperationContext operationContext,
      @Nonnull final String urn,
      @Nonnull final String aspectName) {
    validateConnection();
    Map<String, Pair<Long, Long>> result =
        getVersionRanges(null, urn, ImmutableSet.of(aspectName), false);
    return result.get(aspectName).getSecond();
  }

  @Override
  @Nonnull
  public Pair<Long, Long> getVersionRange(
      OperationContext operationContext, @Nonnull String urn, @Nonnull String aspectName) {
    Map<String, Pair<Long, Long>> result =
        getVersionRanges(operationContext, urn, ImmutableSet.of(aspectName), false);
    return result.get(aspectName);
  }

  @Override
  public long countEntities(OperationContext operationContext) {
    validateConnection();
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .distinct()
            .column(CassandraAspect.URN_COLUMN)
            .build();

    ResultSet rs = _cqlSession.execute(ss);
    // TODO: make sure it doesn't blow up on a large database
    //  Getting a count of distinct values in a Cassandra query doesn't seem to be feasible, but
    // counting them in the app is dangerous
    //  The saving grace here is that the only place where this method is used should only run once,
    // what the database is still young
    return rs.all().size();
  }

  @Override
  public boolean checkIfAspectExists(
      OperationContext operationContext, @Nonnull String aspectName) {
    validateConnection();
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .column(CassandraAspect.URN_COLUMN)
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspectName))
            .limit(1)
            .allowFiltering()
            .build();

    ResultSet rs = _cqlSession.execute(ss);
    return rs.one() != null;
  }

  private Map<String, Pair<Long, Long>> getVersionRanges(
      @Nullable OperationContext opContext,
      @Nonnull final String urn,
      @Nonnull final Set<String> aspectNames,
      boolean forUpdate) {
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .selectors(
                Selector.column(CassandraAspect.URN_COLUMN),
                Selector.column(CassandraAspect.ASPECT_COLUMN),
                Selector.function("min", Selector.column(CassandraAspect.VERSION_COLUMN))
                    .as("min_version"),
                Selector.function("max", Selector.column(CassandraAspect.VERSION_COLUMN))
                    .as("max_version"))
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isEqualTo(literal(urn))
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .in(aspectNamesToLiterals(aspectNames))
            .groupBy(
                ImmutableList.of(
                    Selector.column(CassandraAspect.URN_COLUMN),
                    Selector.column(CassandraAspect.ASPECT_COLUMN)))
            .build();

    ResultSet rs = readSession(opContext, forUpdate).execute(ss);
    Map<String, Pair<Long, Long>> aspectVersionRanges =
        rs.all().stream()
            .collect(
                Collectors.toMap(
                    row -> row.getString(CassandraAspect.ASPECT_COLUMN),
                    row -> Pair.of(row.getLong("min_version"), row.getLong("max_version"))));

    // For each requested aspect that didn't come back from DB, add a version range of (-1, -1)
    for (String aspect : aspectNames) {
      if (!aspectVersionRanges.containsKey(aspect)) {
        aspectVersionRanges.put(aspect, Pair.of(-1L, -1L));
      }
    }

    return aspectVersionRanges;
  }

  @Nonnull
  @Override
  public Optional<EntityAspect> updateAspect(
      OperationContext operationContext,
      @Nullable TransactionContext txContext,
      @Nonnull SystemAspect aspect) {
    validateConnection();
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return Optional.empty();
    }
    EntityAspect updateAspect = aspect.asLatest();
    SimpleStatement statement = generateSaveStatement(updateAspect, false);
    ResultSet rs = _cqlSession.execute(statement);
    return rs.wasApplied() ? Optional.of(updateAspect) : Optional.empty();
  }

  @Nonnull
  @Override
  public Optional<EntityAspect> insertAspect(
      OperationContext operationContext,
      @Nullable TransactionContext txContext,
      @Nonnull SystemAspect aspect,
      long version) {
    validateConnection();
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return Optional.empty();
    }
    EntityAspect insertAspect = aspect.withVersion(version);
    SimpleStatement statement = generateSaveStatement(insertAspect, true);
    ResultSet rs = _cqlSession.execute(statement);
    return rs.wasApplied() ? Optional.of(insertAspect) : Optional.empty();
  }

  // TODO: can further improve by running the sub queries in parallel
  // TODO: look into supporting pagination
  @Override
  @Nonnull
  public Map<EntityAspectIdentifier, EntityAspect> batchGet(
      @Nonnull OperationContext opContext,
      @Nonnull final Set<EntityAspectIdentifier> keys,
      boolean forUpdate) {
    validateConnection();
    return keys.stream()
        .map(key -> getAspect(opContext, key))
        .filter(Objects::nonNull)
        .collect(Collectors.toMap(EntityAspectIdentifier::fromEntityAspect, aspect -> aspect));
  }

  @Override
  @Nullable
  public EntityAspect getAspect(
      @Nonnull OperationContext opContext, @Nonnull EntityAspectIdentifier key) {
    validateConnection();
    return getAspect(opContext, key.getUrn(), key.getAspect(), key.getVersion());
  }

  @Override
  @Nonnull
  public ListResult<String> listLatestAspectMetadata(
      OperationContext operationContext,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      final int start,
      final int pageSize) {
    validateConnection();
    return listAspectMetadata(null, entityName, aspectName, ASPECT_LATEST_VERSION, start, pageSize);
  }

  @Override
  @Nonnull
  public ListResult<String> listAspectMetadata(
      OperationContext operationContext,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      final long version,
      final int start,
      final int pageSize) {

    validateConnection();
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .all()
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspectName))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(version))
            .whereColumn(CassandraAspect.ENTITY_COLUMN)
            .isEqualTo(literal(entityName))
            .allowFiltering()
            .build();

    ResultSet rs = _cqlSession.execute(ss);

    int pageNumber = start / pageSize + 1;
    OffsetPager offsetPager = new OffsetPager(pageSize);
    Page<Row> page = offsetPager.getPage(rs, pageNumber);

    final List<EntityAspect> aspects =
        page.getElements().stream()
            .map(CassandraAspect::rowToEntityAspect)
            .collect(Collectors.toList());

    // TODO: address performance issue for getting total count
    //  https://www.datastax.com/blog/running-count-expensive-cassandra
    SimpleStatement ssCount =
        selectFrom(CassandraAspect.TABLE_NAME)
            .countAll()
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspectName))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(version))
            .whereColumn(CassandraAspect.ENTITY_COLUMN)
            .isEqualTo(literal(entityName))
            .allowFiltering()
            .build();

    long totalCount = _cqlSession.execute(ssCount).one().getLong(0);

    final List<String> aspectMetadatas =
        aspects.stream().map(EntityAspect::getMetadata).collect(Collectors.toList());

    final ListResultMetadata listResultMetadata =
        toListResultMetadata(
            aspects.stream().map(CassandraAspectDao::toExtraInfo).collect(Collectors.toList()));

    return toListResult(
        aspectMetadatas, listResultMetadata, start, pageNumber, pageSize, totalCount);
  }

  @Nonnull
  @Override
  public <T> Optional<T> runInTransactionWithRetry(
      OperationContext operationContext,
      @Nonnull Function<TransactionContext, TransactionResult<T>> block,
      int maxTransactionRetry) {
    validateConnection();
    TransactionContext txContext = TransactionContext.empty(maxTransactionRetry);
    do {
      try {
        // TODO: Try to bend this code to make use of Cassandra batches. This method is called from
        // single-urn operations, so perf should not suffer much
        return block.apply(txContext).getResults();
      } catch (DriverException exception) {
        txContext.addException(exception);
      }
    } while (txContext.shouldAttemptRetry());

    throw new RetryLimitReached(
        "Failed to add after " + maxTransactionRetry + " retries", txContext.lastException());
  }

  private <T> ListResult<T> toListResult(
      @Nonnull final List<T> values,
      final ListResultMetadata listResultMetadata,
      @Nonnull final Integer start,
      @Nonnull final Integer pageNumber,
      @Nonnull final Integer pageSize,
      final long totalCount) {
    final int numPages = (int) (totalCount / pageSize + (totalCount % pageSize == 0 ? 0 : 1));
    final boolean hasNext = pageNumber < numPages;

    final int nextStart =
        (start != null && hasNext) ? (pageNumber * pageSize) : ListResult.INVALID_NEXT_START;

    return ListResult.<T>builder()
        .values(values)
        .metadata(listResultMetadata)
        .nextStart(nextStart)
        .hasNext(hasNext)
        .totalCount((int) totalCount)
        .totalPageCount(numPages)
        .pageSize(pageSize)
        .build();
  }

  @Nonnull
  private ListResultMetadata toListResultMetadata(@Nonnull final List<ExtraInfo> extraInfos) {
    final ListResultMetadata listResultMetadata = new ListResultMetadata();
    listResultMetadata.setExtraInfos(new ExtraInfoArray(extraInfos));
    return listResultMetadata;
  }

  @Nonnull
  private static ExtraInfo toExtraInfo(@Nonnull final EntityAspect aspect) {
    final ExtraInfo extraInfo = new ExtraInfo();
    extraInfo.setVersion(aspect.getVersion());
    extraInfo.setAudit(toAuditStamp(aspect));
    try {
      extraInfo.setUrn(Urn.createFromString(aspect.getUrn()));
    } catch (URISyntaxException e) {
      throw new ModelConversionException(e.getMessage());
    }

    return extraInfo;
  }

  @Nonnull
  private static AuditStamp toAuditStamp(@Nonnull final EntityAspect aspect) {
    final AuditStamp auditStamp = new AuditStamp();
    auditStamp.setTime(aspect.getCreatedOn().getTime());

    try {
      auditStamp.setActor(new Urn(aspect.getCreatedBy()));
      if (aspect.getCreatedFor() != null) {
        auditStamp.setImpersonator(new Urn(aspect.getCreatedFor()));
      }
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
    return auditStamp;
  }

  @Override
  public void deleteAspect(
      OperationContext operationContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspect,
      @Nonnull final Long version) {
    validateConnection();
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    SimpleStatement ss =
        deleteFrom(CassandraAspect.TABLE_NAME)
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isEqualTo(literal(urn.toString()))
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspect))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(version))
            .ifExists()
            .build();

    _cqlSession.execute(ss);
  }

  @Override
  public int deleteUrn(
      @Nonnull OperationContext opContext,
      @Nullable TransactionContext txContext,
      @Nonnull final String urn) {
    return deleteUrnExcept(opContext, txContext, urn, Set.of());
  }

  @Override
  public int deleteUrnExcept(
      @Nonnull OperationContext opContext,
      @Nullable TransactionContext txContext,
      @Nonnull final String urn,
      @Nonnull final Set<String> keptAspectNames) {
    validateConnection();
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return 0;
    }

    Urn urnObj = UrnUtils.getUrn(urn);
    String keyAspectName = opContext.getKeyAspectName(urnObj);
    String entityType = urnObj.getEntityType();

    // While unknown data is tolerated, rows of aspects this registry doesn't know (written by a
    // newer version before a rollback) must go too, or they come back after re-upgrading. Deleting
    // by registry aspect name can't reach them, so delete by urn instead.
    if (handling().toleratesUnknown(opContext.getEntityRegistry(), entityType, null)) {
      return deleteUrnKeeping(urn, keyAspectName, keptAspectNames);
    }
    // Rows of an aspect retired from the type stay until the system-update cleanup removes them,
    // and the registry no longer lists it. Its tombstone matches without regard to case, so its
    // spelling may not be the stored one: delete by urn too.
    if (hasAspectsRetiredFrom(opContext, entityType)) {
      return deleteUrnKeeping(urn, keyAspectName, keptAspectNames);
    }

    // Get all aspect names for this entity type
    Set<String> allAspectNames =
        opContext.getEntityRegistryContext().getEntityAspectNames(entityType);

    // Create list of non-key aspect names
    List<String> nonKeyAspectNames =
        allAspectNames.stream()
            .filter(aspectName -> !aspectName.equals(keyAspectName))
            .filter(aspectName -> !keptAspectNames.contains(aspectName))
            .collect(Collectors.toList());

    ResultSet nonKeyResult = null;
    ResultSet keyResult = null;

    // First, delete all non-key aspects (if any exist)
    if (!nonKeyAspectNames.isEmpty()) {
      SimpleStatement deleteNonKeyAspects =
          deleteFrom(CassandraAspect.TABLE_NAME)
              .whereColumn(CassandraAspect.URN_COLUMN)
              .isEqualTo(literal(urn))
              .whereColumn(CassandraAspect.ASPECT_COLUMN)
              .in(
                  nonKeyAspectNames.stream()
                      .map(QueryBuilder::literal)
                      .collect(Collectors.toList()))
              .build();
      nonKeyResult = _cqlSession.execute(deleteNonKeyAspects);
    }

    // Then, delete the key aspect
    if (!keptAspectNames.contains(keyAspectName)) {
      SimpleStatement deleteKeyAspect =
          deleteFrom(CassandraAspect.TABLE_NAME)
              .whereColumn(CassandraAspect.URN_COLUMN)
              .isEqualTo(literal(urn))
              .whereColumn(CassandraAspect.ASPECT_COLUMN)
              .isEqualTo(literal(keyAspectName))
              .build();
      keyResult = _cqlSession.execute(deleteKeyAspect);
    }

    // TODO: look into how to get around this for counts in Cassandra
    // https://stackoverflow.com/questions/28611459/how-to-know-affected-rows-in-cassandracql
    // Check for errors in both operations
    if ((nonKeyResult != null && nonKeyResult.getExecutionInfo().getErrors().size() > 0)
        || (keyResult != null && keyResult.getExecutionInfo().getErrors().size() > 0)) {
      log.error("Failed to delete URN {} - errors in execution", urn);
      return 0;
    }

    return -1;
  }

  /** Whether the registry retired an aspect from the entity type. */
  private static boolean hasAspectsRetiredFrom(
      @Nonnull final OperationContext opContext, @Nonnull final String entityType) {
    final String typeKey = RetiredNames.key(entityType);
    return opContext.getEntityRegistry().getRetiredNames().getAspects().stream()
        .anyMatch(retired -> RetiredNames.key(retired.getEntity()).equals(typeKey));
  }

  /**
   * Deletes every row of {@code urn} except those of {@code keptAspectNames}, whatever their aspect
   * names. With none kept, the urn's partition is deleted at once; otherwise the ranges of aspect
   * names around the kept ones and the key aspect, then the key aspect last, as by name.
   */
  private int deleteUrnKeeping(
      @Nonnull final String urn,
      @Nonnull final String keyAspectName,
      @Nonnull final Set<String> keptAspectNames) {
    final List<SimpleStatement> deletes = new ArrayList<>();
    if (keptAspectNames.isEmpty()) {
      deletes.add(
          deleteFrom(CassandraAspect.TABLE_NAME)
              .whereColumn(CassandraAspect.URN_COLUMN)
              .isEqualTo(literal(urn))
              .build());
    } else {
      final TreeSet<String> bounds = new TreeSet<>(keptAspectNames);
      bounds.add(keyAspectName);
      String lower = null;
      for (String upper : bounds) {
        deletes.add(aspectRange(urn, lower, upper));
        lower = upper;
      }
      deletes.add(aspectRange(urn, lower, null));
      if (!keptAspectNames.contains(keyAspectName)) {
        deletes.add(
            deleteFrom(CassandraAspect.TABLE_NAME)
                .whereColumn(CassandraAspect.URN_COLUMN)
                .isEqualTo(literal(urn))
                .whereColumn(CassandraAspect.ASPECT_COLUMN)
                .isEqualTo(literal(keyAspectName))
                .build());
      }
    }
    for (SimpleStatement delete : deletes) {
      if (_cqlSession.execute(delete).getExecutionInfo().getErrors().size() > 0) {
        log.error("Failed to delete URN {} - errors in execution", urn);
        return 0;
      }
    }
    return -1;
  }

  /** Deletes the rows of {@code urn} whose aspect name is strictly between the given bounds. */
  @Nonnull
  private static SimpleStatement aspectRange(
      @Nonnull final String urn, @Nullable final String lower, @Nullable final String upper) {
    Delete delete =
        deleteFrom(CassandraAspect.TABLE_NAME)
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isEqualTo(literal(urn));
    if (lower != null) {
      delete = delete.whereColumn(CassandraAspect.ASPECT_COLUMN).isGreaterThan(literal(lower));
    }
    if (upper != null) {
      delete = delete.whereColumn(CassandraAspect.ASPECT_COLUMN).isLessThan(literal(upper));
    }
    return delete.build();
  }

  @Nonnull
  @Override
  public OptionalLong countStoredRows(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityType,
      @Nullable final String aspectName) {
    // The entity type is not part of the key, so counting its rows reads the whole table.
    return OptionalLong.empty();
  }

  @Nonnull
  @Override
  public List<String> listStoredUrns(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityType,
      @Nullable final String aspectName,
      @Nullable final String afterUrn,
      final int limit) {
    validateConnection();
    // Every row carries its urn's entity type in the entity column, so that column stands for the
    // urn prefix. It has no index: this scans the table in token order, the order of the urn
    // partitions, and filters. A page ends after `limit` rows, possibly partway through a urn's
    // rows; the next page starts after that urn's token, and its delete takes the whole urn.
    Select select =
        selectFrom(CassandraAspect.TABLE_NAME)
            .column(CassandraAspect.URN_COLUMN)
            .whereColumn(CassandraAspect.ENTITY_COLUMN)
            .isEqualTo(literal(entityType));
    if (aspectName != null) {
      select = select.whereColumn(CassandraAspect.ASPECT_COLUMN).isEqualTo(literal(aspectName));
    }
    if (afterUrn != null) {
      // Raw, since the query builder won't name "token" as a function: it is a reserved word.
      select = select.whereToken(CassandraAspect.URN_COLUMN).isGreaterThan(raw("token(?)"));
    }
    final Select query = select.limit(limit).allowFiltering();
    final ResultSet rs =
        _cqlSession.execute(afterUrn == null ? query.build() : query.build(afterUrn));

    // One row per aspect version: keep each urn once, in token order.
    final Set<String> urns = new LinkedHashSet<>();
    for (Row row : rs) {
      urns.add(row.getString(CassandraAspect.URN_COLUMN));
    }
    return new ArrayList<>(urns);
  }

  @Override
  public int deleteStoredRows(
      @Nonnull OperationContext opContext,
      @Nonnull final Collection<String> urns,
      @Nullable final String aspectName) {
    validateConnection();
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      throw new AspectWriteDisabledException(READ_ONLY_LOG);
    }
    int deleted = 0;
    for (String urn : urns) {
      // Cassandra doesn't say how many rows a delete removed, so count the urn's rows first. A
      // count within one partition is cheap.
      Select count =
          selectFrom(CassandraAspect.TABLE_NAME)
              .countAll()
              .whereColumn(CassandraAspect.URN_COLUMN)
              .isEqualTo(literal(urn));
      // Deletes the whole partition, or with an aspect the range of its versions; either is one
      // mutation, so an interrupted run leaves all of it or none.
      Delete delete =
          deleteFrom(CassandraAspect.TABLE_NAME)
              .whereColumn(CassandraAspect.URN_COLUMN)
              .isEqualTo(literal(urn));
      if (aspectName != null) {
        count = count.whereColumn(CassandraAspect.ASPECT_COLUMN).isEqualTo(literal(aspectName));
        delete = delete.whereColumn(CassandraAspect.ASPECT_COLUMN).isEqualTo(literal(aspectName));
      }
      final Row countRow = _cqlSession.execute(count.build()).one();
      _cqlSession.execute(delete.build());
      deleted += countRow == null ? 0 : Math.toIntExact(countRow.getLong(0));
    }
    return deleted;
  }

  @Override
  @Nullable
  public EntityAspect getAspect(
      @Nonnull OperationContext opContext,
      @Nonnull String urn,
      @Nonnull String aspectName,
      long version) {
    validateConnection();
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .all()
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isEqualTo(literal(urn))
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspectName))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(version))
            .limit(1)
            .build();

    ResultSet rs = readSession(opContext, false).execute(ss);
    Row row = rs.one();
    return row == null ? null : rowToEntityAspect(row);
  }

  @Override
  @Nonnull
  public ListResult<String> listUrns(
      OperationContext operationContext,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      final int start,
      final int pageSize) {

    validateConnection();
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .columns(
                CassandraAspect.URN_COLUMN,
                CassandraAspect.ASPECT_COLUMN,
                CassandraAspect.VERSION_COLUMN)
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspectName))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(ASPECT_LATEST_VERSION))
            .whereColumn(CassandraAspect.ENTITY_COLUMN)
            .isEqualTo(literal(entityName))
            .allowFiltering()
            .build();

    ResultSet rs = _cqlSession.execute(ss);

    OffsetPager offsetPager = new OffsetPager(pageSize);
    int pageNumber = start / pageSize + 1;

    Page<Row> page = offsetPager.getPage(rs, pageNumber);

    final List<String> urns =
        page.getElements().stream()
            .map(row -> CassandraAspect.rowToAspectIdentifier(row).getUrn())
            .collect(Collectors.toList());

    // TODO: address performance issue for getting total count
    // https://www.datastax.com/blog/running-count-expensive-cassandra
    SimpleStatement ssCount =
        selectFrom(CassandraAspect.TABLE_NAME)
            .countAll()
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspectName))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(ASPECT_LATEST_VERSION))
            .allowFiltering()
            .build();

    long totalCount = _cqlSession.execute(ssCount).one().getLong(0);

    return toListResult(urns, null, start, pageNumber, pageSize, totalCount);
  }

  @Nonnull
  @Override
  public Integer countAspect(
      OperationContext operationContext, @Nonnull String aspectName, @Nullable String urnLike) {
    // Not implemented
    return -1;
  }

  @Nonnull
  @Override
  public Integer countAspect(OperationContext operationContext, final RestoreIndicesArgs args) {
    // Not implemented
    return -1;
  }

  @Nonnull
  @Override
  public List<EntityAspect> getLatestRowsOfUrn(
      @Nonnull OperationContext opContext, @Nonnull String urn) {
    validateConnection();
    // One partition (urn is the partition key); version follows aspect in the clustering key, so
    // filtering on it alone needs ALLOW FILTERING, bounded to this partition's rows.
    final SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .all()
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isEqualTo(literal(urn))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(ASPECT_LATEST_VERSION))
            .allowFiltering()
            .build();
    return _cqlSession.execute(ss).all().stream()
        .map(CassandraAspect::rowToEntityAspect)
        .collect(Collectors.toList());
  }

  @Override
  public int countUrnRows(@Nonnull OperationContext opContext, @Nonnull String urn) {
    // Not implemented
    return -1;
  }

  @Override
  @Nullable
  public <R> R streamAspectBatches(
      @Nonnull final OperationContext operationContext,
      @Nonnull final RestoreIndicesArgs args,
      @Nonnull final Function<PartitionedStream<EbeanAspectV2>, R> consumer) {
    // Not implemented for Cassandra — hand the consumer an empty partitioned stream so it doesn't
    // NPE. There is nothing to scope here.
    try (PartitionedStream<EbeanAspectV2> partitioned =
        PartitionedStream.<EbeanAspectV2>builder()
            .delegateStream(java.util.stream.Stream.empty())
            .build()) {
      return consumer.apply(partitioned);
    }
  }

  @Override
  @Nonnull
  public PartitionedStream<EbeanAspectV2> streamAspectBatchesForMigration(
      @Nonnull final java.util.Map<String, Long> aspectTargetVersions,
      final long afterCreatedOnMs,
      final int batchSize,
      final int limit) {
    // Not implemented for Cassandra — return an empty partitioned stream.
    return PartitionedStream.<EbeanAspectV2>builder()
        .delegateStream(java.util.stream.Stream.empty())
        .build();
  }

  @Override
  @Nonnull
  public Stream<EntityAspect> streamAspects(
      @Nonnull final String entityName, @Nonnull final String aspectName) {
    final SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .all()
            // assumes alpha characters after the entityType prefix
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isGreaterThan(literal(String.join(":", List.of("urn", "li", entityName, ""))))
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isLessThan(
                literal(
                    String.join(
                        ":",
                        List.of(
                            "urn",
                            "li",
                            entityName,
                            "|")))) // this is used for slicing prefixes with alpha characters
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .isEqualTo(literal(aspectName))
            .whereColumn(CassandraAspect.VERSION_COLUMN)
            .isEqualTo(literal(ASPECT_LATEST_VERSION))
            .allowFiltering() // performance impact, however # of properties expected to be
            // relatively small
            .build();

    final ResultSet rs = _cqlSession.execute(ss);
    return rs.all().stream().map(CassandraAspect::rowToEntityAspect);
  }

  @Override
  @Nonnull
  public Iterable<String> listAllUrns(OperationContext operationContext, int start, int pageSize) {
    validateConnection();
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME).column(CassandraAspect.URN_COLUMN).build();

    ResultSet rs = _cqlSession.execute(ss);

    int pageNumber = start / pageSize + 1;
    OffsetPager offsetPager = new OffsetPager(pageSize);
    Page<Row> page = offsetPager.getPage(rs, pageNumber);

    return page.getElements().stream()
        .map(row -> row.getString(CassandraAspect.URN_COLUMN))
        .collect(Collectors.toList());
  }

  @Override
  public Map<String, Map<String, Long>> getNextVersions(
      @Nonnull OperationContext opContext,
      Map<String, Set<String>> urnAspectMap,
      boolean lockLatestForWrite) {
    validateConnection();
    Map<String, Map<String, Long>> result = new HashMap<>();

    for (Map.Entry<String, Set<String>> aspectNames : urnAspectMap.entrySet()) {
      Map<String, Pair<Long, Long>> maxVersions =
          getVersionRanges(
              opContext, aspectNames.getKey(), aspectNames.getValue(), lockLatestForWrite);
      Map<String, Long> nextVersions = new HashMap<>();

      for (String aspectName : aspectNames.getValue()) {
        long latestVersion = maxVersions.get(aspectName).getSecond();
        long nextVal = latestVersion < 0 ? ASPECT_LATEST_VERSION : latestVersion + 1L;
        nextVersions.put(aspectName, nextVal);
      }

      result.put(aspectNames.getKey(), nextVersions);
    }

    return result;
  }

  private SimpleStatement generateSaveStatement(EntityAspect aspect, boolean insert) {
    String entity;
    try {
      entity = (new Urn(aspect.getUrn())).getEntityType();
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
    if (insert) {
      Insert ri =
          insertInto(CassandraAspect.TABLE_NAME)
              .value(CassandraAspect.URN_COLUMN, literal(aspect.getUrn()))
              .value(CassandraAspect.ASPECT_COLUMN, literal(aspect.getAspect()))
              .value(CassandraAspect.VERSION_COLUMN, literal(aspect.getVersion()))
              .value(CassandraAspect.SYSTEM_METADATA_COLUMN, literal(aspect.getSystemMetadata()))
              .value(CassandraAspect.METADATA_COLUMN, literal(aspect.getMetadata()))
              .value(CassandraAspect.CREATED_ON_COLUMN, literal(aspect.getCreatedOn().getTime()))
              .value(CassandraAspect.CREATED_FOR_COLUMN, literal(aspect.getCreatedFor()))
              .value(CassandraAspect.ENTITY_COLUMN, literal(entity))
              .value(CassandraAspect.CREATED_BY_COLUMN, literal(aspect.getCreatedBy()))
              .ifNotExists();
      return ri.build();
    } else {

      UpdateWithAssignments uwa =
          update(CassandraAspect.TABLE_NAME)
              .setColumn(CassandraAspect.METADATA_COLUMN, literal(aspect.getMetadata()))
              .setColumn(
                  CassandraAspect.SYSTEM_METADATA_COLUMN, literal(aspect.getSystemMetadata()))
              .setColumn(
                  CassandraAspect.CREATED_ON_COLUMN, literal(aspect.getCreatedOn().getTime()))
              .setColumn(CassandraAspect.CREATED_BY_COLUMN, literal(aspect.getCreatedBy()))
              .setColumn(CassandraAspect.CREATED_FOR_COLUMN, literal(aspect.getCreatedFor()));

      Update u =
          uwa.whereColumn(CassandraAspect.URN_COLUMN)
              .isEqualTo(literal(aspect.getUrn()))
              .whereColumn(CassandraAspect.ASPECT_COLUMN)
              .isEqualTo(literal(aspect.getAspect()))
              .whereColumn(CassandraAspect.VERSION_COLUMN)
              .isEqualTo(literal(aspect.getVersion()))
              .ifExists();

      return u.build();
    }
  }

  @Override
  public void setWritable(boolean canWrite) {
    this.canWrite = canWrite;
  }

  @Override
  @Nonnull
  public List<EntityAspect> getAspectsInRange(
      @Nonnull OperationContext opContext,
      @Nonnull Urn urn,
      Set<String> aspectNames,
      long startTimeMillis,
      long endTimeMillis) {
    validateConnection();
    SimpleStatement ss =
        selectFrom(CassandraAspect.TABLE_NAME)
            .all()
            .whereColumn(CassandraAspect.URN_COLUMN)
            .isEqualTo(literal(urn.toString()))
            .whereColumn(CassandraAspect.ASPECT_COLUMN)
            .in(aspectNamesToLiterals(aspectNames))
            .whereColumn(CassandraAspect.CREATED_ON_COLUMN)
            .isGreaterThanOrEqualTo(literal(startTimeMillis))
            .whereColumn(CassandraAspect.CREATED_ON_COLUMN)
            .isLessThan(literal(endTimeMillis))
            .allowFiltering()
            .build();

    ResultSet rs = readSession(opContext, false).execute(ss);

    return rs.all().stream().map(CassandraAspect::rowToEntityAspect).collect(Collectors.toList());
  }

  private Iterable<Term> aspectNamesToLiterals(Set<String> aspectNames) {
    return aspectNames.stream().map(QueryBuilder::literal).collect(Collectors.toSet());
  }
}
