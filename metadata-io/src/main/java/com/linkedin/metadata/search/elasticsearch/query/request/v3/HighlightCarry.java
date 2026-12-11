package com.linkedin.metadata.search.elasticsearch.query.request.v3;

import com.linkedin.metadata.search.ExplainMatch;
import com.linkedin.metadata.search.ExplainMatchArray;
import com.linkedin.metadata.search.MatchedFieldArray;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchHitMatches;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import javax.annotation.Nonnull;

/**
 * Holds opted-in source values for one search until the final page is known. Matching runs in
 * {@link #apply}, so rows discarded by reranking are not scanned. {@link #begin} and {@link #clear}
 * also bound {@link StageMatchedFields}, the separate scan a ranking stage uses.
 *
 * <p>A row either captured its source with the hit, or names the document whose matched-field
 * source is read after ranking, only for the rows on the final page. {@link #attempt} decides which
 * for the hits of one search attempt.
 */
public final class HighlightCarry {
  private static final ThreadLocal<Pending> PENDING = new ThreadLocal<>();
  private static final ThreadLocal<Boolean> DEFER_SOURCE = new ThreadLocal<>();

  private HighlightCarry() {}

  /** The document a late-fetch row reads its matched-field source from. */
  public record DocumentKey(@Nonnull String index, @Nonnull String id) {}

  /** The page rows whose matched-field source is read after ranking, and the paths to read. */
  public record LateFetch(@Nonnull List<DocumentKey> documents, @Nonnull List<String> paths) {
    public static final LateFetch NONE = new LateFetch(List.of(), List.of());

    public boolean isEmpty() {
      return documents.isEmpty();
    }
  }

  /** Ends the scope {@link #attempt} opened. */
  public interface Attempt extends AutoCloseable {
    @Override
    void close();
  }

  public static void begin() {
    PENDING.set(new Pending());
    StageMatchedFields.clear();
  }

  public static boolean isDeferred() {
    return PENDING.get() != null;
  }

  /**
   * Opens one search attempt's scope. Inside it, with a pending carry on this thread, {@link
   * #defersSource} returns {@code deferSource}.
   */
  @Nonnull
  public static Attempt attempt(boolean deferSource) {
    Boolean previous = DEFER_SOURCE.get();
    DEFER_SOURCE.set(deferSource);
    return () -> {
      if (previous == null) {
        DEFER_SOURCE.remove();
      } else {
        DEFER_SOURCE.set(previous);
      }
    };
  }

  /** Whether the current attempt reads the matched-field source after ranking. */
  public static boolean defersSource() {
    return isDeferred() && Boolean.TRUE.equals(DEFER_SOURCE.get());
  }

  public static void stash(
      @Nonnull String urn, @Nonnull Function<Boolean, SearchHitMatches> reporter) {
    Pending pending = PENDING.get();
    if (pending != null) {
      pending.rows.put(urn, new CapturedRow(reporter));
    }
  }

  /**
   * Stashes a row whose matched-field source is read from {@code document} after ranking. The
   * reporter receives that source, or null when the read failed or found no document, and whether
   * to explain.
   */
  public static void stashLateFetch(
      @Nonnull String urn,
      @Nonnull DocumentKey document,
      @Nonnull List<String> paths,
      @Nonnull BiFunction<Map<String, Object>, Boolean, SearchHitMatches> reporter) {
    Pending pending = PENDING.get();
    if (pending != null) {
      pending.rows.put(urn, new LateFetchRow(document, paths, reporter));
    }
  }

  /** The late-fetch documents among {@code entities}, and the union of their paths. */
  @Nonnull
  public static LateFetch lateFetch(@Nonnull Collection<SearchEntity> entities) {
    Pending pending = PENDING.get();
    if (pending == null || pending.rows.isEmpty()) {
      return LateFetch.NONE;
    }
    List<DocumentKey> documents = new ArrayList<>();
    Set<String> paths = new LinkedHashSet<>();
    for (SearchEntity entity : entities) {
      if (entity.getEntity() != null
          && pending.rows.get(entity.getEntity().toString()) instanceof LateFetchRow row) {
        documents.add(row.document());
        paths.addAll(row.paths());
      }
    }
    return documents.isEmpty() ? LateFetch.NONE : new LateFetch(documents, List.copyOf(paths));
  }

  /**
   * Reports matched fields for each stashed row of {@code entities}. A late-fetch row reads its
   * source from {@code sources}; a row without a stash keeps its current matches.
   */
  public static void apply(
      @Nonnull Collection<SearchEntity> entities,
      boolean explain,
      @Nonnull Map<DocumentKey, Map<String, Object>> sources) {
    Pending pending = PENDING.get();
    if (pending == null || pending.rows.isEmpty()) {
      return;
    }
    for (SearchEntity entity : entities) {
      if (entity.getEntity() == null) {
        continue;
      }
      Row row = pending.rows.get(entity.getEntity().toString());
      if (row == null) {
        continue;
      }
      SearchHitMatches matches =
          row instanceof LateFetchRow late
              ? late.reporter().apply(sources.get(late.document()), explain)
              : ((CapturedRow) row).reporter().apply(explain);
      entity.setMatchedFields(new MatchedFieldArray(matches.matched()));
      if (explain && !matches.explain().isEmpty()) {
        ExplainMatchArray explained = new ExplainMatchArray();
        for (MatchEvidence evidence : matches.explain()) {
          explained.add(
              new ExplainMatch()
                  .setField(evidence.field())
                  .setValue(evidence.value())
                  .setSubfield(evidence.subfield())
                  .setMode(evidence.mode())
                  .setQuery(evidence.query()));
        }
        entity.setExplainMatches(explained);
      }
    }
  }

  public static void clear() {
    PENDING.remove();
    StageMatchedFields.clear();
  }

  private sealed interface Row permits CapturedRow, LateFetchRow {}

  private record CapturedRow(@Nonnull Function<Boolean, SearchHitMatches> reporter)
      implements Row {}

  private record LateFetchRow(
      @Nonnull DocumentKey document,
      @Nonnull List<String> paths,
      @Nonnull BiFunction<Map<String, Object>, Boolean, SearchHitMatches> reporter)
      implements Row {}

  private static final class Pending {
    private final Map<String, Row> rows = new LinkedHashMap<>();
  }
}
