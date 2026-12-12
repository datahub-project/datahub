package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATAHUB_VIEW_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.view.DataHubViewInfo;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * The search template a View names, on every API. A global View may name only a system or global
 * template; a personal View may also name a personal template whose user owners include the View's
 * creator. Checked pre-commit on the resulting View, so a JSON patch is covered, when the View is
 * created or its template, type, or creator changes. The creator comes from the payload, so a
 * personal template may be newly named only by a write from the creator. An unchanged reference is
 * not checked again, so removing an owner from the template never blocks a later edit of the View.
 * A {@code RESTATE} by the system is not checked; one by any other caller is.
 */
@Setter
@Getter
@Accessors(chain = true)
public class DataHubViewSearchTemplateValidator extends AspectPayloadValidator {
  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    BatchTemplates batch = BatchTemplates.of(changeMCPs);
    List<AspectValidationException> failures = new ArrayList<>();
    for (ChangeMCP change : changeMCPs) {
      if (!DATAHUB_VIEW_INFO_ASPECT_NAME.equals(change.getAspectName())
          || SearchTemplateIntegrity.systemRestate(operationContext, change)
          || ChangeType.DELETE.equals(change.getChangeType())
          || change.getRecordTemplate() == null) {
        continue;
      }
      String failure =
          check(
              operationContext,
              change.getUrn(),
              change.getAuditStamp() == null ? null : change.getAuditStamp().getActor(),
              new DataHubViewInfo(change.getRecordTemplate().data()),
              change.getPreviousRecordTemplate() == null
                  ? null
                  : new DataHubViewInfo(change.getPreviousRecordTemplate().data()),
              batch,
              retrieverContext);
      if (failure != null) {
        failures.add(AspectValidationException.forItem(change, failure));
      }
    }
    return failures.stream();
  }

  @Nullable
  private static String check(
      @Nullable OperationFingerprint operationContext,
      @Nonnull Urn view,
      @Nullable Urn writer,
      @Nonnull DataHubViewInfo info,
      @Nullable DataHubViewInfo previous,
      @Nonnull BatchTemplates batch,
      @Nonnull RetrieverContext retrieverContext) {
    Urn target = template(info);
    if (target == null || unchanged(info, previous)) {
      return null;
    }
    if (!SEARCH_TEMPLATE_ENTITY_NAME.equals(target.getEntityType())) {
      return "View " + view + " names " + target + ", which is not a search template";
    }
    // The template as this batch leaves it: a template written or deleted alongside the View is
    // decided by what the batch writes, not by what is stored.
    Map<String, Aspect> aspects =
        batch.deleted.contains(target)
            ? Map.of()
            : retrieverContext
                .getAspectRetriever()
                .getLatestAspectObjects(
                    operationContext,
                    Set.of(target),
                    Set.of(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, OWNERSHIP_ASPECT_NAME))
                .getOrDefault(target, Map.of());
    SearchTemplateProperties properties =
        batch.properties.containsKey(target)
            ? batch.properties.get(target)
            : SearchTemplateAuthorization.aspect(
                aspects.get(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME), SearchTemplateProperties::new);
    if (properties == null) {
      return "View " + view + " names search template " + target + ", which does not exist";
    }
    Ownership ownership =
        batch.ownership.containsKey(target)
            ? batch.ownership.get(target)
            : SearchTemplateAuthorization.aspect(
                aspects.get(OWNERSHIP_ASPECT_NAME), Ownership::new);
    Urn creator = info.hasCreated() ? info.getCreated().getActor() : null;
    if (!SearchTemplateWriteRules.viewMayReference(
        info.getType(), creator, target, properties, ownership)) {
      return "View "
          + view
          + " cannot use personal search template "
          + target
          + ". A global View may use only global or system templates, and a personal View only"
          + " global or system templates or a personal template its creator owns.";
    }
    // The creator is read from the payload, so only the creator, writing as themselves, may point
    // their View at their personal template; another writer could otherwise name anyone as creator.
    if (SearchTemplateWriteRules.isPersonal(properties)
        && !SearchTemplateWriteRules.isSystem(target, properties)
        && !SYSTEM_ACTOR.equals(writer == null ? null : writer.toString())
        && !Objects.equals(writer, creator)) {
      return "View "
          + view
          + " can use personal search template "
          + target
          + " only when its creator writes it";
    }
    return null;
  }

  @Nullable
  private static Urn template(@Nullable DataHubViewInfo info) {
    if (info == null || info.getDefinition() == null) {
      return null;
    }
    return info.getDefinition().hasSearchTemplate()
        ? info.getDefinition().getSearchTemplate()
        : null;
  }

  private static boolean unchanged(
      @Nonnull DataHubViewInfo info, @Nullable DataHubViewInfo previous) {
    if (previous == null) {
      return false;
    }
    Urn creator = info.hasCreated() ? info.getCreated().getActor() : null;
    Urn previousCreator = previous.hasCreated() ? previous.getCreated().getActor() : null;
    return Objects.equals(template(info), template(previous))
        && info.getType() == previous.getType()
        && Objects.equals(creator, previousCreator);
  }

  /**
   * The search templates this batch writes or deletes. This validator also receives template
   * writes, so a View is checked against a template changed in the same batch; the template's own
   * referrer checks read the index, which does not hold a View written in the same batch.
   */
  private static final class BatchTemplates {
    final Map<Urn, SearchTemplateProperties> properties = new HashMap<>();
    final Map<Urn, Ownership> ownership = new HashMap<>();
    final Set<Urn> deleted = new HashSet<>();

    static BatchTemplates of(@Nonnull Collection<ChangeMCP> changes) {
      BatchTemplates batch = new BatchTemplates();
      for (ChangeMCP change : changes) {
        if (!SEARCH_TEMPLATE_ENTITY_NAME.equals(change.getUrn().getEntityType())) {
          continue;
        }
        String aspect = change.getAspectName();
        if (ChangeType.DELETE.equals(change.getChangeType())) {
          if (SEARCH_TEMPLATE_KEY_ASPECT_NAME.equals(aspect)
              || SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME.equals(aspect)) {
            batch.deleted.add(change.getUrn());
          } else if (OWNERSHIP_ASPECT_NAME.equals(aspect)) {
            batch.ownership.put(change.getUrn(), null);
          }
        } else if (change.getRecordTemplate() != null) {
          if (SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME.equals(aspect)) {
            batch.properties.put(
                change.getUrn(), new SearchTemplateProperties(change.getRecordTemplate().data()));
          } else if (OWNERSHIP_ASPECT_NAME.equals(aspect)) {
            batch.ownership.put(change.getUrn(), new Ownership(change.getRecordTemplate().data()));
          }
        }
      }
      batch.deleted.forEach(batch.properties::remove);
      return batch;
    }
  }
}
