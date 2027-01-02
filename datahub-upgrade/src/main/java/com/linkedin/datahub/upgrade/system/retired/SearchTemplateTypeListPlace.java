package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;

import com.linkedin.data.DataMap;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.search.template.SearchTemplateProperties;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Finds a retired entity type's name in search templates, and leaves every one, with the reason:
 *
 * <ul>
 *   <li>a ranking signal's {@code entityTypes} and {@code excludedEntityTypes}, in {@code
 *       ranking.signals} and {@code ranking.add};
 *   <li>{@code entityTypeBoosts[].entityType};
 *   <li>a route's {@code match.entityTypes}.
 * </ul>
 *
 * <p>An unset or emptied list there means every type, so the cleanup never edits a template. An
 * admin removes the type, and the next run carries on.
 */
public class SearchTemplateTypeListPlace extends TypeListPlace<SearchTemplateProperties> {

  static final String ID = "searchTemplateTypes";

  static final String LEAVE_REASON =
      "the cleanup doesn't edit search templates, where an empty entity-type list means every"
          + " type; an admin removes the type";

  private static final String ASPECT = SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;

  public SearchTemplateTypeListPlace(@Nonnull final AspectDao aspectDao) {
    super(
        ID,
        "search templates' ranking signal, entity-type boost and route type lists",
        aspectDao,
        SEARCH_TEMPLATE_ENTITY_NAME,
        SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME,
        SearchTemplateProperties.class,
        Set.of());
  }

  @Nonnull
  @Override
  protected List<Hit> hits(@Nonnull final DataMap data, @Nonnull final String entityType) {
    final List<Hit> hits = new ArrayList<>();
    final DataMap ranking = map(data, "ranking");
    for (String signals : List.of("signals", "add")) {
      for (DataMap signal : records(ranking, signals)) {
        for (String types : List.of("entityTypes", "excludedEntityTypes")) {
          if (anyNaming(list(signal, types), entityType)) {
            hits.add(
                leave(
                    ASPECT + ".ranking." + signals + "." + types,
                    "/ranking/" + signals + "/*/" + types));
          }
        }
      }
    }
    if (records(data, "entityTypeBoosts").stream()
        .anyMatch(boost -> namesType(boost.get("entityType"), entityType))) {
      hits.add(leave(ASPECT + ".entityTypeBoosts.entityType", "/entityTypeBoosts/*/entityType"));
    }
    if (records(data, "routes").stream()
        .anyMatch(route -> anyNaming(list(map(route, "match"), "entityTypes"), entityType))) {
      hits.add(leave(ASPECT + ".routes.match.entityTypes", "/routes/*/match/entityTypes"));
    }
    return hits;
  }

  @Nonnull
  private static Hit leave(@Nonnull final String field, @Nonnull final String path) {
    return new Hit(field, path, null, LEAVE_REASON);
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(
        CoveredField.field("searchTemplateProperties", "/ranking/signals/*/entityTypes"),
        CoveredField.field("searchTemplateProperties", "/ranking/signals/*/excludedEntityTypes"),
        CoveredField.field("searchTemplateProperties", "/ranking/add/*/entityTypes"),
        CoveredField.field("searchTemplateProperties", "/ranking/add/*/excludedEntityTypes"),
        CoveredField.field("searchTemplateProperties", "/entityTypeBoosts/*/entityType"),
        CoveredField.field("searchTemplateProperties", "/routes/*/match/entityTypes"));
  }
}
