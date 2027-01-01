package com.linkedin.metadata.search.elasticsearch.query.v3;

import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetMappingsRequest;
import org.opensearch.cluster.metadata.MappingMetadata;

/**
 * The number and date fields of each Search V3 index, read from the engine and cached per index. A
 * decay function or {@code field_value_factor} on a field an index does not map fails every shard
 * of that index, so an engine-stage signal reads a field only where every searched index maps it
 * with the type the signal needs. V3 maps a structured property only on the indices of the entity
 * types its definition lists, a registry field only on the indices of the entities that declare it,
 * and a mapping can lag a new definition.
 *
 * <p>Concurrent searches that miss the same index share one read. A read that fails is remembered
 * for {@link #UNREADABLE_SECONDS} seconds, so a cluster that cannot answer is asked again at most
 * that often per index, and its warning is logged once per read.
 */
@Slf4j
final class IndexFieldMappings {
  private static final String PROPERTIES = "properties";
  private static final String TYPE = "type";

  /** How long a mapping that could not be read stays unreadable before it is read again. */
  static final long UNREADABLE_SECONDS = 30;

  static final Set<String> NUMERIC_TYPES =
      Set.of(
          "long",
          "integer",
          "short",
          "byte",
          "double",
          "float",
          "half_float",
          "scaled_float",
          "unsigned_long");

  static final Set<String> DATE_TYPES = Set.of("date", "date_nanos");

  /** Whether every searched index maps a field with a type a signal reads. */
  enum Coverage {
    /** Every searched index maps it with one of the types. */
    MAPPED,
    /**
     * A searched index does not map it, maps it with another type, or has no concrete index behind
     * its name.
     */
    UNMAPPED,
    /** The mapping of a searched index could not be read. */
    UNREADABLE
  }

  /**
   * Per index name, one entry per concrete index behind it: each number or date field path, dotted
   * from the root, and its mapped type. Null {@code concrete} records a read that failed at {@code
   * readAtNanos}.
   */
  private record IndexFields(@Nullable List<Map<String, String>> concrete, long readAtNanos) {}

  private final Cache<String, IndexFields> byIndex;
  private final Ticker ticker;

  IndexFieldMappings(long ttlSeconds, @Nonnull Ticker ticker) {
    this.ticker = ticker;
    this.byIndex =
        CacheBuilder.newBuilder()
            .ticker(ticker)
            .expireAfterWrite(Math.max(ttlSeconds, 0), TimeUnit.SECONDS)
            .maximumSize(500)
            .build();
  }

  /**
   * Whether every V3 index {@code entitySpecs} search maps {@code field}, a dotted path such as
   * {@code usagePercentile30d}, {@code structuredProperties.<name>} or {@code
   * structuredProperties._versioned.<name>.<version>.<type>}, with one of {@code types}. The
   * indices are checked in turn and the first that does not map it decides the result.
   */
  @Nonnull
  Coverage coverage(
      @Nonnull OperationContext opContext,
      @Nonnull Collection<EntitySpec> entitySpecs,
      @Nonnull String field,
      @Nonnull Set<String> types) {
    if (field.isBlank() || entitySpecs.isEmpty()) {
      return Coverage.UNMAPPED;
    }
    IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    Set<String> indices = new LinkedHashSet<>();
    for (EntitySpec spec : entitySpecs) {
      indices.add(convention.getEntityIndexNameV3(opContext, V3IndexKeys.resolve(spec)));
    }
    for (String index : indices) {
      List<Map<String, String>> concrete = fields(opContext, index);
      if (concrete == null) {
        return Coverage.UNREADABLE;
      }
      // Empty: no concrete index behind the name, so nothing there maps the field
      if (concrete.isEmpty()) {
        return Coverage.UNMAPPED;
      }
      for (Map<String, String> paths : concrete) {
        String type = paths.get(field);
        if (type == null || !types.contains(type)) {
          return Coverage.UNMAPPED;
        }
      }
    }
    return Coverage.MAPPED;
  }

  /** The fields of each concrete index behind {@code index}, or null when they cannot be read. */
  @Nullable
  private List<Map<String, String>> fields(
      @Nonnull OperationContext opContext, @Nonnull String index) {
    IndexFields entry = load(opContext, index);
    if (entry.concrete() == null
        && ticker.read() - entry.readAtNanos() >= TimeUnit.SECONDS.toNanos(UNREADABLE_SECONDS)) {
      // Only the search that removes the failed entry reads again; the rest wait for that read.
      byIndex.asMap().remove(index, entry);
      entry = load(opContext, index);
    }
    return entry.concrete();
  }

  @Nonnull
  private IndexFields load(@Nonnull OperationContext opContext, @Nonnull String index) {
    try {
      return byIndex.get(index, () -> read(opContext, index));
    } catch (ExecutionException | UncheckedExecutionException e) {
      return new IndexFields(null, ticker.read());
    }
  }

  @Nonnull
  private IndexFields read(@Nonnull OperationContext opContext, @Nonnull String index) {
    try {
      GetMappingsRequest request =
          new GetMappingsRequest()
              .indices(index)
              .indicesOptions(IndicesOptions.lenientExpandOpen());
      List<Map<String, String>> concrete = new ArrayList<>();
      for (MappingMetadata mapping :
          SearchClients.forEntityIndices(opContext, index)
              .getIndexMapping(opContext, request, RequestOptions.DEFAULT)
              .mappings()
              .values()) {
        Map<String, String> paths = new HashMap<>();
        flatten(childMap(mapping.getSourceAsMap(), PROPERTIES), "", paths);
        concrete.add(Map.copyOf(paths));
      }
      return new IndexFields(List.copyOf(concrete), ticker.read());
    } catch (IOException | RuntimeException e) {
      log.warn(
          "Could not read the mapping of index {}; its engine-stage number and date signals are"
              + " neutral for {}s: {}",
          index,
          UNREADABLE_SECONDS,
          e.toString());
      log.debug("Mapping read failure for index {}", index, e);
      return new IndexFields(null, ticker.read());
    }
  }

  /**
   * Adds each number or date field under {@code properties} to {@code paths}, keyed by its dotted
   * path. Each object level nests its children under {@code properties}; a multi-field under {@code
   * fields} is not a path a signal reads. A versioned property is a nested object ({@code
   * _versioned.<name>.<version>.<type>}).
   */
  private static void flatten(
      @Nonnull Map<String, Object> properties,
      @Nonnull String prefix,
      @Nonnull Map<String, String> paths) {
    for (Map.Entry<String, Object> entry : properties.entrySet()) {
      if (!(entry.getValue() instanceof Map<?, ?> node)) {
        continue;
      }
      String path = prefix + entry.getKey();
      if (node.get(TYPE) instanceof String type
          && (NUMERIC_TYPES.contains(type) || DATE_TYPES.contains(type))) {
        paths.putIfAbsent(path, type);
      }
      if (node.get(PROPERTIES) instanceof Map<?, ?>) {
        flatten(childMap(castMap(node), PROPERTIES), path + ".", paths);
      }
    }
  }

  @Nonnull
  private static Map<String, Object> childMap(
      @Nonnull Map<String, Object> parent, @Nonnull String key) {
    Object value = parent.get(key);
    return value instanceof Map ? castMap(value) : Map.of();
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> castMap(@Nonnull Object value) {
    return (Map<String, Object>) value;
  }
}
