package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.SearchTemplateAuthorization.aspect;
import static com.linkedin.metadata.aspect.validation.SearchTemplateAuthorization.record;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.view.DataHubViewInfo;
import com.linkedin.view.DataHubViewType;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What a valid stored search template looks like, whoever writes it, checked pre-commit on the
 * resulting aspect so a JSON patch and an async write applied by the consumer are covered:
 *
 * <ul>
 *   <li>a system template is never PERSONAL;
 *   <li>a template references only system or global templates;
 *   <li>a personal template keeps at least one user owner;
 *   <li>a template does not become personal while a referrer would no longer be allowed to use it.
 * </ul>
 *
 * A {@code RESTATE} by the system re-writes data that was valid when it was written, from restore
 * and reindex jobs, and is not checked. Any caller can send a {@code RESTATE}, so one that is not a
 * system operation is checked like any other write.
 */
final class SearchTemplateIntegrity {
  private SearchTemplateIntegrity() {}

  @Nonnull
  static List<AspectValidationException> check(
      @Nullable OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changes,
      @Nonnull RetrieverContext retrieverContext) {
    Batch batch = Batch.of(changes);
    AspectRetriever retriever = retrieverContext.getAspectRetriever();
    List<AspectValidationException> failures = new ArrayList<>();
    for (ChangeMCP change : changes) {
      if (systemRestate(operationContext, change)
          || ChangeType.DELETE.equals(change.getChangeType())) {
        continue;
      }
      String failure =
          switch (change.getAspectName()) {
            case SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME ->
                properties(operationContext, change, batch, retriever, retrieverContext);
            case OWNERSHIP_ASPECT_NAME -> ownership(operationContext, change, batch, retriever);
            default -> null;
          };
      if (failure != null) {
        failures.add(AspectValidationException.forItem(change, failure));
      }
    }
    return failures;
  }

  /** A {@code RESTATE} run as the system, which restore and reindex jobs send. */
  static boolean systemRestate(
      @Nullable OperationFingerprint operationContext, @Nonnull ChangeMCP change) {
    return ChangeType.RESTATE.equals(change.getChangeType())
        && operationContext != null
        && operationContext.isSystemAuth();
  }

  @Nullable
  private static String properties(
      @Nullable OperationFingerprint operationContext,
      @Nonnull ChangeMCP change,
      @Nonnull Batch batch,
      @Nonnull AspectRetriever retriever,
      @Nonnull RetrieverContext retrieverContext) {
    SearchTemplateProperties properties =
        record(change.getRecordTemplate(), SearchTemplateProperties::new);
    if (properties == null) {
      return null;
    }
    Urn urn = change.getUrn();
    boolean personal = SearchTemplateWriteRules.isPersonal(properties);
    if (personal && SearchTemplateWriteRules.isSystem(urn, properties)) {
      return "System search template " + urn + " cannot be PERSONAL";
    }
    for (Urn target : SearchTemplateWriteRules.references(properties)) {
      if (target.equals(urn)) {
        continue;
      }
      SearchTemplateProperties targetProperties =
          batch.properties(target, () -> stored(operationContext, retriever, target));
      // A missing target is reported by the existence checks.
      if (targetProperties != null
          && !SearchTemplateWriteRules.templateMayReference(target, targetProperties)) {
        return "Search template "
            + urn
            + " references personal search template "
            + target
            + ". A template may reference only global or system templates.";
      }
    }
    if (!personal) {
      return null;
    }
    Ownership owners =
        batch.ownership(urn, () -> storedOwnership(operationContext, retriever, urn));
    if (SearchTemplateWriteRules.userOwners(owners).isEmpty()) {
      return "Personal search template " + urn + " must have at least one user owner";
    }
    SearchTemplateProperties previous =
        record(change.getPreviousRecordTemplate(), SearchTemplateProperties::new);
    // A template created personal is checked too: a URN that templates or Views still name, left by
    // a delete the index had not caught up with, must not become someone's personal template.
    if (previous == null || !SearchTemplateWriteRules.isPersonal(previous)) {
      return takeBack(
          operationContext,
          urn,
          owners,
          batch,
          retriever,
          retrieverContext,
          previous == null ? "create personal" : "make personal");
    }
    return null;
  }

  @Nullable
  private static String ownership(
      @Nullable OperationFingerprint operationContext,
      @Nonnull ChangeMCP change,
      @Nonnull Batch batch,
      @Nonnull AspectRetriever retriever) {
    Urn urn = change.getUrn();
    SearchTemplateProperties properties =
        batch.properties(urn, () -> stored(operationContext, retriever, urn));
    if (!SearchTemplateWriteRules.isPersonal(properties)) {
      return null;
    }
    Ownership owners = record(change.getRecordTemplate(), Ownership::new);
    return SearchTemplateWriteRules.userOwners(owners).isEmpty()
        ? "Personal search template " + urn + " must keep at least one user owner"
        : null;
  }

  /**
   * A template that becomes personal must not leave a referrer that may no longer use it: any
   * template, since templates reference only global templates; a global View; or a personal View
   * whose creator is not one of the template's owners. A referrer deleted in the same batch, or one
   * that drops the reference in it, does not block.
   */
  @Nullable
  private static String takeBack(
      @Nullable OperationFingerprint operationContext,
      @Nonnull Urn urn,
      @Nullable Ownership owners,
      @Nonnull Batch batch,
      @Nonnull AspectRetriever retriever,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull String action) {
    SearchTemplateReferrers.Found templates =
        SearchTemplateReferrers.templates(urn, retrieverContext);
    List<Urn> blockingTemplates = new ArrayList<>();
    for (Urn referrer : templates.urns()) {
      if (batch.deleted.contains(referrer)) {
        continue;
      }
      SearchTemplateProperties proposed = batch.properties.get(referrer);
      if (proposed != null && !SearchTemplateReferrers.references(proposed, urn)) {
        continue;
      }
      blockingTemplates.add(referrer);
    }
    Set<Urn> userOwners = SearchTemplateWriteRules.userOwners(owners);
    SearchTemplateReferrers.Found views = SearchTemplateReferrers.views(urn, retrieverContext);
    // Referrers past the page are not read, so they cannot be cleared and block
    long unread = templates.unread() + views.unread();
    if (blockingTemplates.isEmpty() && views.urns().isEmpty() && unread == 0) {
      return null;
    }
    Map<Urn, DataHubViewInfo> viewInfos =
        SearchTemplateReferrers.viewInfos(operationContext, retriever, views.urns());
    List<SearchTemplateReferrers.Referrer> blocking =
        new ArrayList<>(
            SearchTemplateReferrers.describeTemplates(
                operationContext, retriever, blockingTemplates));
    blocking.addAll(
        SearchTemplateReferrers.blockingViews(
            viewInfos,
            info ->
                urn.equals(info.getDefinition().getSearchTemplate())
                    && (info.getType() != DataHubViewType.PERSONAL
                        || !info.hasCreated()
                        || !userOwners.contains(info.getCreated().getActor()))));
    if (blocking.isEmpty() && unread == 0) {
      return null;
    }
    return SearchTemplateReferrers.describe(action, urn, blocking, blocking.size() + unread);
  }

  @Nullable
  private static SearchTemplateProperties stored(
      @Nullable OperationFingerprint operationContext,
      @Nonnull AspectRetriever retriever,
      @Nonnull Urn urn) {
    return aspect(
        retriever.getLatestAspectObject(
            operationContext, urn, SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME),
        SearchTemplateProperties::new);
  }

  @Nullable
  private static Ownership storedOwnership(
      @Nullable OperationFingerprint operationContext,
      @Nonnull AspectRetriever retriever,
      @Nonnull Urn urn) {
    return aspect(
        retriever.getLatestAspectObject(operationContext, urn, OWNERSHIP_ASPECT_NAME),
        Ownership::new);
  }

  /**
   * The aspects the batch writes, by template, which replace what is stored. A null ownership is
   * one the batch deletes, so the template is left with no owners.
   */
  private static final class Batch {
    final Map<Urn, SearchTemplateProperties> properties = new HashMap<>();
    final Map<Urn, Ownership> ownership = new HashMap<>();
    final Set<Urn> deleted = new HashSet<>();

    static Batch of(@Nonnull Collection<ChangeMCP> changes) {
      Batch batch = new Batch();
      for (ChangeMCP change : changes) {
        Urn urn = change.getUrn();
        String aspect = change.getAspectName();
        if (ChangeType.DELETE.equals(change.getChangeType())) {
          if (SEARCH_TEMPLATE_KEY_ASPECT_NAME.equals(aspect)
              || SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME.equals(aspect)) {
            batch.deleted.add(urn);
          } else if (OWNERSHIP_ASPECT_NAME.equals(aspect)) {
            batch.ownership.put(urn, null);
          }
          continue;
        }
        if (SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME.equals(aspect)) {
          SearchTemplateProperties written =
              record(change.getRecordTemplate(), SearchTemplateProperties::new);
          if (written != null) {
            batch.properties.put(urn, written);
          }
        } else if (OWNERSHIP_ASPECT_NAME.equals(aspect)) {
          Ownership written = record(change.getRecordTemplate(), Ownership::new);
          if (written != null) {
            batch.ownership.put(urn, written);
          }
        }
      }
      return batch;
    }

    @Nullable
    SearchTemplateProperties properties(
        @Nonnull Urn urn, @Nonnull Supplier<SearchTemplateProperties> stored) {
      if (properties.containsKey(urn)) {
        return properties.get(urn);
      }
      return deleted.contains(urn) ? null : stored.get();
    }

    @Nullable
    Ownership ownership(@Nonnull Urn urn, @Nonnull Supplier<Ownership> stored) {
      return ownership.containsKey(urn) ? ownership.get(urn) : stored.get();
    }
  }
}
