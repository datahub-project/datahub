package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATAHUB_VIEW_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATAHUB_VIEW_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.utils.CriterionUtils.buildConjunctiveCriterion;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.view.DataHubViewInfo;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Finds the templates and Views that reference a search template, through the search index, and
 * names them with their owners in a refusal. Runs as the write's context, which reads every
 * template and View, so the list includes referrers the writer cannot read; it shows URNs and
 * owners, never names or bodies. The index is eventually consistent: a referrer written moments
 * before may be missed, as for the existing parent check.
 */
final class SearchTemplateReferrers {
  /** Referrers read per kind. More are counted from the hit total and not read. */
  static final int PAGE = 100;

  /** Referrers named in a refusal. The rest are counted. */
  static final int NAMED = 20;

  private SearchTemplateReferrers() {}

  /** One template or View that references a template. */
  record Referrer(@Nonnull Urn urn, boolean view, @Nonnull Set<Urn> owners) {}

  /** The referrers found, and how many there are in all; for templates, an upper bound. */
  record Found(@Nonnull List<Urn> urns, long total) {
    /** Referrers past the page, which are not read and so cannot be cleared. */
    long unread() {
      return Math.max(0, total - urns.size());
    }
  }

  /**
   * Templates whose own references include {@code target}, through {@code referencedTemplates}.
   * Templates stored before that field existed are found through {@code parent} only, until the
   * schema migration ({@code SearchTemplatePropertiesMigrationMutator}) fills the field.
   */
  @Nonnull
  static Found templates(@Nonnull Urn target, @Nonnull RetrieverContext retrieverContext) {
    Found byReference =
        search(SEARCH_TEMPLATE_ENTITY_NAME, "referencedTemplates", target, retrieverContext);
    Found byParent = search(SEARCH_TEMPLATE_ENTITY_NAME, "parent", target, retrieverContext);
    Set<Urn> urns = new LinkedHashSet<>(byReference.urns());
    urns.addAll(byParent.urns());
    urns.remove(target);
    // Each search reads one page, and the two can hold different templates, so the hits past each
    // page are added. The searches overlap once templates are rewritten, so a template may be
    // counted twice, which only refuses more. A hit on the template itself is not unread.
    return new Found(new ArrayList<>(urns), urns.size() + byReference.unread() + byParent.unread());
  }

  /** Views whose definition names {@code target}. */
  @Nonnull
  static Found views(@Nonnull Urn target, @Nonnull RetrieverContext retrieverContext) {
    return search(DATAHUB_VIEW_ENTITY_NAME, "searchTemplate", target, retrieverContext);
  }

  @Nonnull
  private static Found search(
      @Nonnull String entity,
      @Nonnull String field,
      @Nonnull Urn target,
      @Nonnull RetrieverContext retrieverContext) {
    Filter filter = new Filter();
    filter.setOr(
        new ConjunctiveCriterionArray(
            buildConjunctiveCriterion(buildCriterion(field, Condition.EQUAL, target.toString()))));
    ScrollResult page =
        retrieverContext.getSearchRetriever().scroll(List.of(entity), filter, null, PAGE);
    List<Urn> urns = new ArrayList<>();
    if (page != null && page.getEntities() != null) {
      for (SearchEntity entry : page.getEntities()) {
        urns.add(entry.getEntity());
      }
    }
    long total = page != null && page.hasNumEntities() ? page.getNumEntities() : urns.size();
    return new Found(urns, Math.max(total, urns.size()));
  }

  /** Each template with its user owners. */
  @Nonnull
  static List<Referrer> describeTemplates(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull AspectRetriever retriever,
      @Nonnull List<Urn> templates) {
    Map<Urn, Map<String, Aspect>> aspects =
        templates.isEmpty()
            ? Map.of()
            : retriever.getLatestAspectObjects(
                operationContext, new LinkedHashSet<>(templates), Set.of(OWNERSHIP_ASPECT_NAME));
    List<Referrer> referrers = new ArrayList<>();
    for (Urn urn : templates) {
      Aspect ownership = aspects.getOrDefault(urn, Map.of()).get(OWNERSHIP_ASPECT_NAME);
      referrers.add(
          new Referrer(
              urn,
              false,
              SearchTemplateWriteRules.userOwners(
                  ownership == null || ownership.data() == null
                      ? null
                      : new Ownership(ownership.data()))));
    }
    return referrers;
  }

  /** Each View with its info, or null when the View is gone. */
  @Nonnull
  static Map<Urn, DataHubViewInfo> viewInfos(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull AspectRetriever retriever,
      @Nonnull List<Urn> views) {
    if (views.isEmpty()) {
      return Map.of();
    }
    Map<Urn, Map<String, Aspect>> aspects =
        retriever.getLatestAspectObjects(
            operationContext, new LinkedHashSet<>(views), Set.of(DATAHUB_VIEW_INFO_ASPECT_NAME));
    Map<Urn, DataHubViewInfo> infos = new LinkedHashMap<>();
    for (Urn urn : views) {
      Aspect info = aspects.getOrDefault(urn, Map.of()).get(DATAHUB_VIEW_INFO_ASPECT_NAME);
      if (info != null && info.data() != null) {
        infos.put(urn, new DataHubViewInfo(info.data()));
      }
    }
    return infos;
  }

  /** A View named in a refusal, with its creator as its owner. */
  @Nonnull
  static Referrer view(@Nonnull Urn urn, @Nonnull DataHubViewInfo info) {
    Set<Urn> owners = new LinkedHashSet<>();
    if (info.hasCreated() && info.getCreated().getActor() != null) {
      owners.add(info.getCreated().getActor());
    }
    return new Referrer(urn, true, owners);
  }

  /** The Views among {@code views} that {@code blocks} accepts, as referrers. */
  @Nonnull
  static List<Referrer> blockingViews(
      @Nonnull Map<Urn, DataHubViewInfo> views, @Nonnull Predicate<DataHubViewInfo> blocks) {
    List<Referrer> referrers = new ArrayList<>();
    views.forEach(
        (urn, info) -> {
          if (blocks.test(info)) {
            referrers.add(view(urn, info));
          }
        });
    return referrers;
  }

  /**
   * A refusal naming the first {@link #NAMED} referrers and their owners, and counting the rest.
   * {@code total} is how many there are in all, at least {@code referrers.size()}.
   */
  @Nonnull
  static String describe(
      @Nonnull String action, @Nonnull Urn target, @Nonnull List<Referrer> referrers, long total) {
    StringBuilder message =
        new StringBuilder("Cannot ")
            .append(action)
            .append(" search template ")
            .append(target)
            .append(" while it is used by: ");
    int named = Math.min(NAMED, referrers.size());
    for (int i = 0; i < named; i++) {
      Referrer referrer = referrers.get(i);
      if (i > 0) {
        message.append("; ");
      }
      message.append(referrer.view() ? "view " : "search template ").append(referrer.urn());
      message
          .append(" (owners: ")
          .append(
              referrer.owners().isEmpty()
                  ? "none"
                  : String.join(", ", referrer.owners().stream().map(Urn::toString).toList()))
          .append(")");
    }
    long more = Math.max(total, referrers.size()) - named;
    if (more > 0 && named > 0) {
      message.append("; and ").append(more).append(" more");
    } else if (more > 0) {
      message.append(more).append(" templates or Views past the ones this check reads");
    }
    message.append(
        named > 0
            ? ". Ask those owners to remove the reference first."
            : ". Remove the references first.");
    return message.toString();
  }

  /** True when {@code target} is among the template's own references. */
  static boolean references(@Nullable SearchTemplateProperties properties, @Nonnull Urn target) {
    return properties != null && SearchTemplateWriteRules.references(properties).contains(target);
  }
}
