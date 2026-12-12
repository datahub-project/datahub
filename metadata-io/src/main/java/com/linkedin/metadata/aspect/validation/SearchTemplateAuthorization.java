package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import io.datahubproject.metadata.context.OperationContext;
import jakarta.json.JsonObject;
import jakarta.json.JsonPatch;
import jakarta.json.JsonValue;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Who may write a search template, on every API, at proposal time where the caller's session is
 * known. Decisions read the stored template and owners, never ones proposed in the same batch, so a
 * caller cannot make themselves an owner and edit in one write; proposed owners count only when the
 * template is created. A trusted system operation is not checked here. What a valid stored template
 * looks like, whoever writes it, is checked pre-commit by {@link SearchTemplateIntegrity}.
 */
final class SearchTemplateAuthorization {
  private static final String MANAGES = PoliciesConfig.MANAGE_GLOBAL_SEARCH_TEMPLATES.getType();

  private SearchTemplateAuthorization() {}

  @Nonnull
  static List<AspectValidationException> check(
      @Nullable OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> items,
      @Nonnull RetrieverContext retrieverContext,
      @Nullable AuthorizationSession session) {
    if (items.isEmpty() || skips(operationContext, session)) {
      return List.of();
    }
    if (session == null) {
      return List.of(
          AspectValidationException.forAuth(
              items.iterator().next(),
              "No authentication details found, cannot authorize change."));
    }
    Batch batch = Batch.of(items);
    Map<Urn, Map<String, Aspect>> stored = stored(operationContext, batch.urns, retrieverContext);
    Supplier<Boolean> managesGlobal =
        memoize(
            () -> AuthUtil.isAuthorized(session, PoliciesConfig.MANAGE_GLOBAL_SEARCH_TEMPLATES));
    List<AspectValidationException> failures = new ArrayList<>();
    for (BatchItem item : items) {
      Urn urn = item.getUrn();
      Map<String, Aspect> aspects = stored.getOrDefault(urn, Map.of());
      SearchTemplateProperties storedProperties =
          aspect(
              aspects.get(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME), SearchTemplateProperties::new);
      Ownership storedOwnership = aspect(aspects.get(OWNERSHIP_ASPECT_NAME), Ownership::new);
      Urn writer = writer(session, item);
      Context context =
          new Context(
              item,
              writer,
              storedProperties,
              SearchTemplateWriteRules.isOwner(storedOwnership, writer),
              managesGlobal);
      String failure = decide(context, batch);
      if (failure != null) {
        failures.add(AspectValidationException.forAuth(item, failure));
      }
    }
    return failures;
  }

  @Nonnull
  private static Supplier<Boolean> memoize(@Nonnull Supplier<Boolean> supplier) {
    Boolean[] value = new Boolean[1];
    return () -> {
      if (value[0] == null) {
        value[0] = supplier.get();
      }
      return value[0];
    };
  }

  /**
   * A trusted system operation is not checked. Neither is a session with no request context: an
   * async proposal was authorized on the API thread before it was queued, and the consumer replays
   * it, as the other aspect authorization validators skip it.
   */
  private static boolean skips(
      @Nullable OperationFingerprint operationContext, @Nullable AuthorizationSession session) {
    if (AbstractAspectAuthorizationValidator.isTrustedSystemOperation(operationContext, session)) {
      return true;
    }
    return session instanceof OperationContext opContext && opContext.getRequestContext() == null;
  }

  @Nullable
  private static String decide(@Nonnull Context context, @Nonnull Batch batch) {
    BatchItem item = context.item();
    Urn urn = item.getUrn();
    if (SearchTemplateWriteRules.isSystem(urn, context.stored())) {
      return "System search template " + urn + " can only be changed by the system";
    }
    String aspect = item.getAspectName();
    boolean delete = ChangeType.DELETE.equals(item.getChangeType());
    if (SEARCH_TEMPLATE_KEY_ASPECT_NAME.equals(aspect)) {
      return delete ? update(context, "delete") : null;
    }
    if (OWNERSHIP_ASPECT_NAME.equals(aspect)) {
      return ownership(context, batch, delete);
    }
    if (!SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME.equals(aspect)) {
      return null;
    }
    if (delete) {
      return update(context, "delete");
    }
    if (ChangeType.PATCH.equals(item.getChangeType())) {
      return patch(context);
    }
    SearchTemplateProperties proposed =
        record(item.getRecordTemplate(), SearchTemplateProperties::new);
    if (proposed == null) {
      return null;
    }
    if (!proposed.isEditable()) {
      return "Only the system can set editable to false on search template " + urn;
    }
    return context.stored() == null ? create(context, proposed, batch) : upsert(context, proposed);
  }

  @Nullable
  private static String create(
      @Nonnull Context context, @Nonnull SearchTemplateProperties proposed, @Nonnull Batch batch) {
    Urn urn = context.item().getUrn();
    if (!proposed.hasType() || proposed.getType() == null) {
      return "Set type to PERSONAL or GLOBAL when creating search template " + urn;
    }
    SearchTemplateType type = SearchTemplateWriteRules.effectiveType(proposed);
    if (type == SearchTemplateType.PERSONAL) {
      Ownership owners = batch.ownership.get(urn);
      if (!SearchTemplateWriteRules.isOwner(owners, context.writer())) {
        return "A personal search template must name its creator, "
            + context.writer()
            + ", as an owner in the same write: "
            + urn;
      }
      return null;
    }
    return SearchTemplateWriteRules.canCreate(type, context.managesGlobal().get())
        ? null
        : "Creating global search template " + urn + " requires " + MANAGES;
  }

  @Nullable
  private static String upsert(
      @Nonnull Context context, @Nonnull SearchTemplateProperties proposed) {
    String denied = update(context, "change");
    if (denied != null) {
      return denied;
    }
    SearchTemplateProperties stored = context.stored();
    Urn urn = context.item().getUrn();
    if (stored.hasType() && (!proposed.hasType() || proposed.getType() == null)) {
      return "The type of search template " + urn + " cannot be cleared";
    }
    SearchTemplateType from = SearchTemplateWriteRules.effectiveType(stored);
    SearchTemplateType to = SearchTemplateWriteRules.effectiveType(proposed);
    if (SearchTemplateWriteRules.canChangeType(
        from, to, context.owner(), context.managesGlobal().get())) {
      return null;
    }
    return to == SearchTemplateType.GLOBAL
        ? "Making search template " + urn + " global requires an owner who holds " + MANAGES
        : "Only an owner can make search template " + urn + " personal";
  }

  /**
   * A JSON patch cannot change {@code type} or {@code editable}, so those changes are always
   * upserts whose new value is known here. The rest of a patch is an update.
   */
  @Nullable
  private static String patch(@Nonnull Context context) {
    Urn urn = context.item().getUrn();
    if (context.stored() == null) {
      return "Search template " + urn + " must be created with a full write, not a patch";
    }
    JsonPatch patch =
        context.item() instanceof MCPItem mcp ? PatchOperationUtils.resolveJsonPatch(mcp) : null;
    if (patch == null) {
      return "Unreadable patch on search template " + urn;
    }
    for (JsonValue op : patch.toJsonArray()) {
      JsonObject fields = op.asJsonObject();
      if (guarded(fields.getString("path", ""))
          || (fields.containsKey("from") && guarded(fields.getString("from", "")))) {
        return "Change type or editable on search template "
            + urn
            + " with a full write, not a patch";
      }
    }
    return update(context, "change");
  }

  private static boolean guarded(@Nonnull String pointer) {
    return pointer.isEmpty()
        || pointer.equals("/")
        || pointer.equals("/type")
        || pointer.startsWith("/type/")
        || pointer.equals("/editable")
        || pointer.startsWith("/editable/");
  }

  @Nullable
  private static String ownership(@Nonnull Context context, @Nonnull Batch batch, boolean delete) {
    Urn urn = context.item().getUrn();
    if (context.stored() == null) {
      // The template's create authorizes the owners it is created with.
      return batch.propertiesWritten.contains(urn)
          ? null
          : "Owners can be written only on an existing search template: " + urn;
    }
    if (delete
        && SearchTemplateWriteRules.isPersonal(context.stored())
        && !batch.deleted.contains(urn)) {
      return "A personal search template keeps its owners; delete the template instead: " + urn;
    }
    return update(context, "change the owners of");
  }

  /** An update or delete under the stored type. */
  @Nullable
  private static String update(@Nonnull Context context, @Nonnull String action) {
    SearchTemplateProperties stored = context.stored();
    if (stored == null) {
      return null;
    }
    SearchTemplateType type = SearchTemplateWriteRules.effectiveType(stored);
    // An owner needs no privilege, so the privilege is only looked up for a non-owner.
    boolean manages = !context.owner() && context.managesGlobal().get();
    if (SearchTemplateWriteRules.canUpdate(type, context.owner(), manages)) {
      return null;
    }
    Urn urn = context.item().getUrn();
    return type == SearchTemplateType.PERSONAL
        ? "Only an owner can " + action + " personal search template " + urn
        : "Only an owner or a holder of " + MANAGES + " can " + action + " search template " + urn;
  }

  /** The acting user: the session's actor, otherwise the item's audit stamp. */
  @Nullable
  private static Urn writer(@Nonnull AuthorizationSession session, @Nonnull BatchItem item) {
    if (session instanceof OperationContext opContext
        && opContext.getSessionActorContext() != null
        && opContext.getSessionActorContext().getActorUrn() != null) {
      return opContext.getSessionActorContext().getActorUrn();
    }
    return item.getAuditStamp() == null ? null : item.getAuditStamp().getActor();
  }

  @Nonnull
  private static Map<Urn, Map<String, Aspect>> stored(
      @Nullable OperationFingerprint operationContext,
      @Nonnull Set<Urn> urns,
      @Nonnull RetrieverContext retrieverContext) {
    if (urns.isEmpty()) {
      return Map.of();
    }
    Map<Urn, Map<String, Aspect>> found =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObjects(
                operationContext,
                urns,
                Set.of(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, OWNERSHIP_ASPECT_NAME));
    return found == null ? Map.of() : found;
  }

  @Nullable
  static <T extends RecordTemplate> T aspect(
      @Nullable Aspect aspect, @Nonnull Function<DataMap, T> of) {
    return aspect == null || aspect.data() == null ? null : of.apply(aspect.data());
  }

  @Nullable
  static <T extends RecordTemplate> T record(
      @Nullable RecordTemplate record, @Nonnull Function<DataMap, T> of) {
    return record == null || record.data() == null ? null : of.apply(record.data());
  }

  private record Context(
      @Nonnull BatchItem item,
      @Nullable Urn writer,
      @Nullable SearchTemplateProperties stored,
      boolean owner,
      @Nonnull Supplier<Boolean> managesGlobal) {}

  /** What the batch proposes, by template. */
  private static final class Batch {
    final Set<Urn> urns = new LinkedHashSet<>();
    final Map<Urn, Ownership> ownership = new HashMap<>();
    final Set<Urn> propertiesWritten = new HashSet<>();
    final Set<Urn> deleted = new HashSet<>();

    static Batch of(@Nonnull Collection<? extends BatchItem> items) {
      Batch batch = new Batch();
      for (BatchItem item : items) {
        Urn urn = item.getUrn();
        batch.urns.add(urn);
        boolean delete = ChangeType.DELETE.equals(item.getChangeType());
        String aspect = item.getAspectName();
        if (delete
            && (SEARCH_TEMPLATE_KEY_ASPECT_NAME.equals(aspect)
                || SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME.equals(aspect))) {
          batch.deleted.add(urn);
        } else if (!delete && OWNERSHIP_ASPECT_NAME.equals(aspect)) {
          Ownership owners = record(item.getRecordTemplate(), Ownership::new);
          if (owners != null) {
            batch.ownership.put(urn, owners);
          }
        } else if (!delete
            && SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME.equals(aspect)
            && item.getRecordTemplate() != null) {
          batch.propertiesWritten.add(urn);
        }
      }
      return batch;
    }
  }
}
