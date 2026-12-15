package com.linkedin.metadata.search.elasticsearch.query.template;

import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.config.search.SearchTemplateConfiguration;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The template URNs configuration names under {@code
 * elasticsearch.search.v3.templates.defaults.<seed>}: a slot per engine key, such as {@code
 * opensearch2}, and a {@code default} slot. No template name is fixed in code; every seed, the
 * autocomplete one included, is read from there.
 */
public final class SearchTemplateSeeds {
  public static final String FULLTEXT = "fulltext";
  public static final String STRUCTURED = "structured";
  public static final String AUTOCOMPLETE = "autocomplete";
  public static final String DEFAULT_SLOT = "default";

  private SearchTemplateSeeds() {}

  /**
   * The seed's URNs for this engine in the order to try them: its engine slot, then its {@code
   * default} slot. Empty when neither is set.
   */
  @Nonnull
  public static List<String> candidates(
      @Nonnull SearchTemplateConfiguration templates,
      @Nonnull String seed,
      @Nullable SearchClientShim.SearchEngineType engineType) {
    Map<String, Object> slots =
        templates.getDefaults() == null ? null : templates.getDefaults().get(seed);
    List<String> urns = new ArrayList<>();
    for (String key : List.of(SearchTemplateDialects.engineKey(engineType), DEFAULT_SLOT)) {
      String urn = urnAt(slots, key);
      if (urn != null && !urns.contains(urn)) {
        urns.add(urn);
      }
    }
    return List.copyOf(urns);
  }

  /**
   * The seed's {@code default} URN.
   *
   * @throws IllegalStateException when the seed has no {@code default} slot
   */
  @Nonnull
  public static String requireDefault(
      @Nonnull SearchTemplateConfiguration templates, @Nonnull String seed) {
    String urn =
        urnAt(
            templates.getDefaults() == null ? null : templates.getDefaults().get(seed),
            DEFAULT_SLOT);
    if (urn == null) {
      throw new IllegalStateException(
          "elasticsearch.search.v3.templates.defaults."
              + seed
              + "."
              + DEFAULT_SLOT
              + " must name a search template");
    }
    return urn;
  }

  /** The URN in one slot of a slot map, or null when the slot is unset or blank. */
  @Nullable
  static String urnAt(@Nullable Map<String, Object> slots, @Nonnull String key) {
    if (slots == null) {
      return null;
    }
    Object value = slots.get(key);
    if (value instanceof String urn && !urn.isBlank()) {
      return urn;
    }
    return null;
  }

  /** The template settings, or empty settings when the configuration has none. */
  @Nonnull
  public static SearchTemplateConfiguration templates(
      @Nonnull ElasticSearchConfiguration configuration) {
    if (configuration.getSearch() == null
        || configuration.getSearch().getV3() == null
        || configuration.getSearch().getV3().getTemplates() == null) {
      return new SearchTemplateConfiguration();
    }
    return configuration.getSearch().getV3().getTemplates();
  }

  /** The engine serving search v3 for this request, or null when it cannot be read. */
  @Nullable
  public static SearchClientShim.SearchEngineType engineType(@Nonnull OperationContext opContext) {
    try {
      return opContext
          .getSearchContext()
          .requireSearchClusterAccess()
          .engineTypeFor(SearchComponent.SEARCH_V3);
    } catch (RuntimeException e) {
      return null;
    }
  }
}
