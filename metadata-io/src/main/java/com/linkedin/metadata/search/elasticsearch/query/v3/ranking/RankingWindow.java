package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateCapabilities.WindowSizer;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Ranking window sizes. A window is a template's {@code window} passed through its {@code
 * windowSizer}: {@code fixed} (also what an unset sizer reads as) keeps it, and {@code tokenCurve}
 * caps it by the query's shape. The engine stage ({@code ranking.rescore}) rescores that many hits
 * per shard. The window stage (the top-level ranking fields) is for a {@code postProcess} component
 * that implements it; its window is how many fetched hits that component reads.
 */
public final class RankingWindow {
  private static final Pattern WHITESPACE = Pattern.compile("\\s+");

  /** A dotted name with this many dots or more is a deep path, which caps the window. */
  private static final int DEEP_PATH_DOTS = 3;

  /** Window cap for a deep dotted path, and for three or four tokens. */
  private static final int WIDE_CAP = 100;

  /** Window cap for two or five tokens. */
  private static final int MEDIUM_CAP = 75;

  /** Window cap for one token, or for six or more. */
  private static final int NARROW_CAP = 50;

  private RankingWindow() {}

  /** {@code window} sized by {@code windowSizer} for this query. */
  public static int size(@Nullable String query, int window, @Nullable String windowSizer) {
    if (WindowSizer.TOKEN_CURVE.is(windowSizer)) {
      return tokenCurve(query, window);
    }
    return window;
  }

  /**
   * The token curve: one token caps the window at 50, two at 75, three or four at 100, five at 75,
   * and six or more at 50. A query with one or two dots is a qualified name and keeps the window;
   * three or more dots cap it at 100. Tokens are split on whitespace. The curve only lowers the
   * window, never raises it.
   */
  public static int tokenCurve(@Nullable String query, int window) {
    if (query == null) {
      return window;
    }
    String trimmed = query.trim();
    if (trimmed.indexOf('.') >= 0) {
      long dots = trimmed.chars().filter(c -> c == '.').count();
      return dots >= DEEP_PATH_DOTS ? Math.min(window, WIDE_CAP) : window;
    }
    int tokens = trimmed.isEmpty() ? 1 : WHITESPACE.split(trimmed).length;
    int cap;
    if (tokens >= 6 || tokens == 1) {
      cap = NARROW_CAP;
    } else if (tokens == 2 || tokens == 5) {
      cap = MEDIUM_CAP;
    } else {
      cap = WIDE_CAP;
    }
    return Math.min(window, cap);
  }

  /**
   * The engine-stage window for this query: {@code ranking.rescore.window} (unset is {@code
   * defaultWindow}) sized by its {@code windowSizer}. When the window stage has signals and a
   * {@code window}, the engine window is raised to at least the window stage's window, sized the
   * same way, so a {@code postProcess} component that implements the window stage reads only hits
   * the engine stage scored. Capped at {@code maxWindow}, and never below 1.
   */
  public static int engineWindow(
      @Nonnull SearchTemplateRanking ranking,
      @Nonnull SearchTemplateRankingRescore rescore,
      @Nullable String query,
      int defaultWindow,
      int maxWindow) {
    int window =
        size(
            query,
            rescore.hasWindow() && rescore.getWindow() != null
                ? rescore.getWindow()
                : defaultWindow,
            rescore.getWindowSizer());
    boolean windowStage =
        ranking.hasSignals() && ranking.getSignals() != null && !ranking.getSignals().isEmpty();
    if (windowStage && ranking.hasWindow() && ranking.getWindow() != null) {
      window = Math.max(window, size(query, ranking.getWindow(), ranking.getWindowSizer()));
    }
    return Math.max(1, Math.min(window, maxWindow));
  }
}
