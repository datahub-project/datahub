package com.linkedin.metadata.service;

import static com.linkedin.metadata.Constants.CORP_USER_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_SYSTEM_IDS;

import com.linkedin.common.Owner;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.search.template.SearchTemplateDefaultRoute;
import com.linkedin.search.template.SearchTemplateLadder;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRoute;
import com.linkedin.search.template.SearchTemplateType;
import com.linkedin.view.DataHubViewType;
import java.net.URISyntaxException;
import java.util.LinkedHashSet;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Who may write a search template, and which templates a template or a View may reference. Pure
 * decisions over stored values, shared by {@code SearchTemplateValidator}, the View reference
 * validator, and the GraphQL resolvers so they cannot drift. Callers load the aspects and decide
 * whether the writer holds {@code MANAGE_GLOBAL_SEARCH_TEMPLATES}.
 *
 * <p>A template is PERSONAL or GLOBAL, as a View is. Unset type is GLOBAL. A system template (a
 * shipped id, or {@code editable: false}) counts as global and only the system changes it. An owner
 * is a user listed in the template's {@code ownership} aspect; group owners do not count.
 */
public final class SearchTemplateWriteRules {
  private SearchTemplateWriteRules() {}

  /** The type a stored or proposed template has. Unset is GLOBAL. */
  @Nonnull
  public static SearchTemplateType effectiveType(@Nullable SearchTemplateProperties properties) {
    if (properties == null || !properties.hasType() || properties.getType() == null) {
      return SearchTemplateType.GLOBAL;
    }
    SearchTemplateType type = properties.getType();
    // A type written by a newer release reads as the safer, owner-only kind.
    return type == SearchTemplateType.$UNKNOWN ? SearchTemplateType.PERSONAL : type;
  }

  public static boolean isPersonal(@Nullable SearchTemplateProperties properties) {
    return effectiveType(properties) == SearchTemplateType.PERSONAL;
  }

  /** A shipped template id. Only the system writes it, and it cannot be deleted. */
  public static boolean isSystemId(@Nonnull Urn urn) {
    return SEARCH_TEMPLATE_ENTITY_NAME.equals(urn.getEntityType())
        && urn.getEntityKey().size() == 1
        && SEARCH_TEMPLATE_SYSTEM_IDS.contains(urn.getEntityKey().get(0));
  }

  /** A shipped id or a template marked not editable. System classification wins over type. */
  public static boolean isSystem(@Nonnull Urn urn, @Nullable SearchTemplateProperties properties) {
    return isSystemId(urn) || (properties != null && !properties.isEditable());
  }

  /** The user owners of a template. Group owners are left out. */
  @Nonnull
  public static Set<Urn> userOwners(@Nullable Ownership ownership) {
    Set<Urn> owners = new LinkedHashSet<>();
    if (ownership == null || !ownership.hasOwners() || ownership.getOwners() == null) {
      return owners;
    }
    for (Owner owner : ownership.getOwners()) {
      if (owner.getOwner() != null
          && CORP_USER_ENTITY_NAME.equals(owner.getOwner().getEntityType())) {
        owners.add(owner.getOwner());
      }
    }
    return owners;
  }

  public static boolean isOwner(@Nullable Ownership ownership, @Nullable Urn actor) {
    return actor != null && userOwners(ownership).contains(actor);
  }

  /** Any authenticated user creates a personal template; a global one needs the privilege. */
  public static boolean canCreate(@Nonnull SearchTemplateType type, boolean managesGlobal) {
    return type == SearchTemplateType.PERSONAL || managesGlobal;
  }

  /**
   * Update or delete under the stored type. A personal template only by an owner; a global one by
   * an owner or a manager. A system template is decided before this, and never here.
   */
  public static boolean canUpdate(
      @Nonnull SearchTemplateType storedType, boolean owner, boolean managesGlobal) {
    return storedType == SearchTemplateType.PERSONAL ? owner : owner || managesGlobal;
  }

  /**
   * Make global needs an owner who also holds the privilege, so the privilege cannot be skipped by
   * creating a personal template and promoting it. Take back needs an owner only. Whether a take
   * back would break a referrer is decided separately, from the index.
   */
  public static boolean canChangeType(
      @Nonnull SearchTemplateType from,
      @Nonnull SearchTemplateType to,
      boolean owner,
      boolean managesGlobal) {
    if (from == to) {
      return true;
    }
    return to == SearchTemplateType.GLOBAL ? owner && managesGlobal : owner;
  }

  /**
   * The templates a template names itself: {@code parent}, {@code routes[].template}, {@code
   * defaultRoute.template}, {@code ladder.next}, {@code ladder.parallel[]}, and {@code
   * ranking.template}. Inherited references are left out; the template that sets them is checked
   * for them. A {@code ranking.template} that is not a URN is left out; the body check rejects it.
   */
  @Nonnull
  public static Set<Urn> references(@Nonnull SearchTemplateProperties properties) {
    Set<Urn> references = new LinkedHashSet<>();
    if (properties.hasParent() && properties.getParent() != null) {
      references.add(properties.getParent());
    }
    if (properties.hasRoutes() && properties.getRoutes() != null) {
      for (SearchTemplateRoute route : properties.getRoutes()) {
        if (route.getTemplate() != null) {
          references.add(route.getTemplate());
        }
      }
    }
    SearchTemplateDefaultRoute defaultRoute = properties.getDefaultRoute();
    if (defaultRoute != null && defaultRoute.hasTemplate() && defaultRoute.getTemplate() != null) {
      references.add(defaultRoute.getTemplate());
    }
    SearchTemplateLadder ladder = properties.getLadder();
    if (ladder != null) {
      if (ladder.hasNext() && ladder.getNext() != null) {
        references.add(ladder.getNext());
      }
      if (ladder.hasParallel() && ladder.getParallel() != null) {
        references.addAll(ladder.getParallel());
      }
    }
    SearchTemplateRanking ranking = properties.getRanking();
    if (ranking != null && ranking.hasTemplate() && ranking.getTemplate() != null) {
      Urn target = parseOrNull(ranking.getTemplate());
      if (target != null) {
        references.add(target);
      }
    }
    return references;
  }

  @Nullable
  private static Urn parseOrNull(@Nonnull String value) {
    if (value.isBlank()) {
      return null;
    }
    try {
      return Urn.createFromString(value.trim());
    } catch (URISyntaxException e) {
      return null;
    }
  }

  /**
   * Whether any template may reference {@code target}: a system or global template. No template,
   * personal or global, references a personal template.
   */
  public static boolean templateMayReference(
      @Nonnull Urn target, @Nullable SearchTemplateProperties targetProperties) {
    return isSystem(target, targetProperties) || !isPersonal(targetProperties);
  }

  /**
   * Whether a View may name {@code target}. Any View may name a system or global template. A
   * personal View may also name a personal template whose user owners include the View's creator.
   */
  public static boolean viewMayReference(
      @Nonnull DataHubViewType viewType,
      @Nullable Urn viewCreator,
      @Nonnull Urn target,
      @Nullable SearchTemplateProperties targetProperties,
      @Nullable Ownership targetOwnership) {
    if (templateMayReference(target, targetProperties)) {
      return true;
    }
    return viewType == DataHubViewType.PERSONAL && isOwner(targetOwnership, viewCreator);
  }
}
