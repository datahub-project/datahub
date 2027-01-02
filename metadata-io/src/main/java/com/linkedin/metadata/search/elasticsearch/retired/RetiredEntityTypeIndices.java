package com.linkedin.metadata.search.elasticsearch.retired;

import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.search.elasticsearch.SearchClients;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.IndexDeletionUtils;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.action.support.IndicesOptions;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.indices.GetIndexRequest;

/**
 * Finds and drops the indices a retired entity type owns: its Search V2 entity index, its semantic
 * index and its timeseries aspect indices, with their reindex backing and rollback copies.
 *
 * <p>Each family is found by expanding a wildcard to exact names. A name is kept only if it matches
 * the family's naming convention for this type under the operation's prefix, so the expansion can't
 * pick up another type ({@code foo} versus {@code foobar}) or another tenant whose prefix starts
 * with this one ({@code acme} versus {@code acme_corp}). Names the expansion returns that match no
 * family are reported, never dropped. Timeseries aspect names aren't known once the type is gone,
 * so any aspect name is accepted; aspect names hold no {@code _}, which is what tells this type's
 * indices from another tenant's.
 */
@Slf4j
public class RetiredEntityTypeIndices {

  /** The index families a type owns, each with the component whose cluster holds them. */
  public enum Family {
    ENTITY(SearchComponent.SEARCH_V2),
    SEMANTIC(SearchComponent.SEMANTIC),
    TIMESERIES(SearchComponent.TIMESERIES);

    private final SearchComponent component;

    Family(@Nonnull final SearchComponent component) {
      this.component = component;
    }

    @Nonnull
    public SearchComponent getComponent() {
      return component;
    }
  }

  /** A concrete index of the type. */
  public record OwnIndex(@Nonnull Family family, @Nonnull String name) {}

  /**
   * @param indices the type's concrete indices, sorted by name
   * @param ignored names the wildcards matched that aren't the type's, which are left alone
   */
  public record Found(@Nonnull List<OwnIndex> indices, @Nonnull List<String> ignored) {

    public Found {
      indices = List.copyOf(indices);
      ignored = List.copyOf(ignored);
    }
  }

  /**
   * @param dropped indices that are gone, including any that were already gone
   * @param failed indices that couldn't be dropped, with the reason
   */
  public record Dropped(@Nonnull List<String> dropped, @Nonnull Map<String, String> failed) {

    public Dropped {
      dropped = List.copyOf(dropped);
      failed = Map.copyOf(failed);
    }
  }

  /**
   * What may follow an index name to make a reindex backing or rollback copy: {@code _<millis>}, or
   * {@code _<version>_<millis>} with the version's dots turned into underscores.
   */
  private static final Pattern COPY_SUFFIX = Pattern.compile("(?:[0-9a-z][0-9a-z_\\-]*_)?[0-9]+");

  /** Markers of index names; a copy suffix that holds one is another index's name. */
  private static final List<String> NAME_MARKERS = List.of("index_v", "aspect_v", "semantic");

  private static final Pattern ASPECT_NAME = Pattern.compile("[a-z0-9]+");

  private static final IndicesOptions EXPAND_LENIENT =
      IndicesOptions.fromOptions(true, true, true, true);

  /** The type's indices that exist now. */
  @Nonnull
  public Found find(OperationContext opContext, @Nonnull final String entityType) {
    final IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    final String entityAlias = convention.getEntityIndexName(opContext, entityType);
    final String semanticAlias = convention.getEntityIndexNameSemantic(opContext, entityType);
    final String timeseriesHead = timeseriesHead(convention, opContext, entityType);

    final List<OwnIndex> indices = new ArrayList<>();
    final TreeSet<String> ignored = new TreeSet<>();
    final Map<Family, String> patterns = new LinkedHashMap<>();
    patterns.put(Family.ENTITY, entityAlias + "*");
    patterns.put(Family.SEMANTIC, semanticAlias + "*");
    patterns.put(
        Family.TIMESERIES, timeseriesHead + "*" + IndexConvention.TIMESERIES_INDEX_MARKER + "*");
    for (Map.Entry<Family, String> pattern : patterns.entrySet()) {
      for (String name : expand(opContext, pattern.getKey().getComponent(), pattern.getValue())) {
        final Optional<Family> family = classify(name, entityAlias, semanticAlias, timeseriesHead);
        if (family.isEmpty()) {
          ignored.add(name);
        } else if (family.get() == pattern.getKey()) {
          indices.add(new OwnIndex(family.get(), name));
        }
        // A name of another family is picked up by that family's own wildcard.
      }
    }
    indices.sort(Comparator.comparing(OwnIndex::name));
    return new Found(indices, new ArrayList<>(ignored));
  }

  /**
   * A retired aspect's timeseries index on the type, with its reindex backing and rollback copies,
   * and the indices behind it when its name is an alias. The name comes from the index convention,
   * not from the registry, so it's the same whether or not the loaded registry still knows an
   * aspect of that name on another type.
   */
  @Nonnull
  public Found findTimeseries(
      OperationContext opContext,
      @Nonnull final String entityType,
      @Nonnull final String aspectName) {
    final String index =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getTimeseriesAspectIndexName(opContext, entityType, aspectName);
    final TreeSet<String> ignored = new TreeSet<>();
    final List<OwnIndex> indices =
        indexAndCopies(opContext, Family.TIMESERIES.getComponent(), index, ignored).stream()
            .map(name -> new OwnIndex(Family.TIMESERIES, name))
            .toList();
    return new Found(indices, new ArrayList<>(ignored));
  }

  /**
   * The concrete indices of {@code index} that exist: the index itself, or the indices behind it
   * when it's an alias, and every index named as a reindex backing or rollback copy of it, such as
   * an old backing index kept so the alias can be swapped back. Sorted by name.
   *
   * @param ignored collects names the wildcard matched that are neither {@code index} nor a copy of
   *     it, which are left alone
   */
  @Nonnull
  public static List<String> indexAndCopies(
      OperationContext opContext,
      @Nonnull final SearchComponent component,
      @Nonnull final String index,
      @Nonnull final Collection<String> ignored) {
    final TreeSet<String> names = new TreeSet<>(expand(opContext, component, index));
    for (String name : expand(opContext, component, index + "*")) {
      if (isIndexOrCopy(index, name)) {
        names.add(name);
      } else if (!names.contains(name)) {
        ignored.add(name);
      }
    }
    return new ArrayList<>(names);
  }

  /** Drops each index; one that's already gone counts as dropped. */
  @Nonnull
  public Dropped drop(OperationContext opContext, @Nonnull final List<OwnIndex> indices) {
    final List<String> dropped = new ArrayList<>();
    final Map<String, String> failed = new LinkedHashMap<>();
    for (OwnIndex index : indices) {
      final SearchClientShim<?> client =
          SearchClients.forComponent(opContext, index.family().getComponent());
      try {
        IndexDeletionUtils.deleteConcreteIndex(client, opContext, index.name());
        dropped.add(index.name());
      } catch (Exception e) {
        if (isIndexNotFound(e)) {
          log.info("Index {} was already gone", index.name());
          dropped.add(index.name());
        } else {
          log.warn("Couldn't drop index {}", index.name(), e);
          failed.put(index.name(), String.valueOf(e.getMessage()));
        }
      }
    }
    return new Dropped(dropped, failed);
  }

  /**
   * Which family of the type {@code name} belongs to, if any.
   *
   * @param timeseriesHead the operation's timeseries prefix token, the lower-cased type and {@code
   *     _}
   */
  @Nonnull
  static Optional<Family> classify(
      @Nonnull final String name,
      @Nonnull final String entityAlias,
      @Nonnull final String semanticAlias,
      @Nonnull final String timeseriesHead) {
    if (isIndexOrCopy(entityAlias, name)) {
      return Optional.of(Family.ENTITY);
    }
    if (isIndexOrCopy(semanticAlias, name)) {
      return Optional.of(Family.SEMANTIC);
    }
    if (isTimeseriesIndexOrCopy(timeseriesHead, name)) {
      return Optional.of(Family.TIMESERIES);
    }
    return Optional.empty();
  }

  /** Whether {@code name} is {@code alias} itself or a reindex backing or rollback copy of it. */
  static boolean isIndexOrCopy(@Nonnull final String alias, @Nonnull final String name) {
    if (name.equals(alias)) {
      return true;
    }
    if (!name.startsWith(alias + "_")) {
      return false;
    }
    final String suffix = name.substring(alias.length() + 1);
    return COPY_SUFFIX.matcher(suffix).matches()
        && NAME_MARKERS.stream().noneMatch(suffix::contains);
  }

  /**
   * Whether {@code name} is a timeseries aspect index of the type, for any aspect, or a copy of
   * one.
   */
  static boolean isTimeseriesIndexOrCopy(
      @Nonnull final String timeseriesHead, @Nonnull final String name) {
    if (!name.startsWith(timeseriesHead)) {
      return false;
    }
    final String rest = name.substring(timeseriesHead.length());
    final int marker = rest.indexOf(IndexConvention.TIMESERIES_INDEX_MARKER);
    if (marker <= 0) {
      return false;
    }
    final String aspect = rest.substring(0, marker);
    return ASPECT_NAME.matcher(aspect).matches()
        && isIndexOrCopy(timeseriesHead + aspect + IndexConvention.TIMESERIES_INDEX_MARKER, name);
  }

  @Nonnull
  private static String timeseriesHead(
      @Nonnull final IndexConvention convention,
      OperationContext opContext,
      @Nonnull final String entityType) {
    final String prefixToken =
        convention
            .getPrefix(opContext, SearchComponent.TIMESERIES)
            .map(prefix -> prefix + "_")
            .orElse("");
    return (prefixToken + entityType + "_").toLowerCase(Locale.ROOT);
  }

  @Nonnull
  private static List<String> expand(
      OperationContext opContext,
      @Nonnull final SearchComponent component,
      @Nonnull final String pattern) {
    final GetIndexRequest request = new GetIndexRequest(pattern).indicesOptions(EXPAND_LENIENT);
    try {
      return Arrays.asList(
          SearchClients.forComponent(opContext, component)
              .getIndex(opContext, request, RequestOptions.DEFAULT)
              .getIndices());
    } catch (Exception e) {
      if (isIndexNotFound(e)) {
        return List.of();
      }
      throw new IllegalStateException("Couldn't list indices matching " + pattern, e);
    }
  }

  private static boolean isIndexNotFound(@Nullable final Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause.getMessage() != null && cause.getMessage().contains("index_not_found_exception")) {
        return true;
      }
    }
    return false;
  }
}
