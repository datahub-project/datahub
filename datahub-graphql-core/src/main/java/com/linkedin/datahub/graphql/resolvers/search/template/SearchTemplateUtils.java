package com.linkedin.datahub.graphql.resolvers.search.template;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_ENTITY_NAME;

import com.datahub.util.RecordUtils;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.exception.ValidationException;
import com.linkedin.metadata.service.SearchTemplateService;
import com.linkedin.metadata.service.SearchTemplateWriteRules;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Who may write a search template through GraphQL, decided with {@link SearchTemplateWriteRules}
 * over what is stored. Owners and type always come from the stored template, never from the input.
 * A system operation is allowed: the validator's authorization check skips one, so these checks are
 * never stricter than the validator, which still refuses deleting a shipped system template.
 */
public class SearchTemplateUtils {

  /**
   * The refusal for an update, type change, or delete, naming the rules since the decision is not
   * shown to the caller otherwise.
   */
  public static final String UNAUTHORIZED_TO_CHANGE =
      "Unauthorized to change this search template. Only its owners can change a personal"
          + " template; its owners or holders of the Manage Global Search Templates privilege can"
          + " change a global one, and making a template global needs an owner who holds that"
          + " privilege. System templates cannot be changed. Please contact your DataHub"
          + " administrator.";

  private SearchTemplateUtils() {}

  /**
   * Whether the actor may create a template of {@code type}: any user a PERSONAL one, a holder of
   * Manage Global Search Templates a GLOBAL one.
   */
  public static boolean canCreateSearchTemplate(
      @Nonnull SearchTemplateType type, @Nonnull QueryContext context) {
    Objects.requireNonNull(type, "type must not be null");
    Objects.requireNonNull(context, "context must not be null");
    if (context.getOperationContext().isSystemAuth()) {
      return true;
    }
    // A personal template needs no privilege, so the authorizer is not asked for one.
    final boolean managesGlobal =
        type != SearchTemplateType.PERSONAL
            && AuthorizationUtils.canManageGlobalSearchTemplates(context);
    return SearchTemplateWriteRules.canCreate(type, managesGlobal);
  }

  /**
   * Whether the actor may update or delete the template and, when {@code newType} is given, change
   * its type to it. A system template is refused. Whether a change to PERSONAL would break a
   * referrer is decided when the write is validated, not here.
   *
   * @param systemOperationContext reads the stored template, so a caller who cannot read it still
   *     gets a decision over its real owners and type
   * @throws IllegalArgumentException if the template does not exist
   */
  public static boolean canUpdateSearchTemplate(
      @Nonnull OperationContext systemOperationContext,
      @Nonnull SearchTemplateService service,
      @Nonnull Urn urn,
      @Nullable SearchTemplateType newType,
      @Nonnull QueryContext context) {
    Objects.requireNonNull(context, "context must not be null");
    if (context.getOperationContext().isSystemAuth()) {
      return true;
    }
    final StoredTemplate stored = load(systemOperationContext, service, urn);
    if (SearchTemplateWriteRules.isSystem(urn, stored.properties())) {
      return false;
    }
    final SearchTemplateType storedType =
        SearchTemplateWriteRules.effectiveType(stored.properties());
    final boolean owner = SearchTemplateWriteRules.isOwner(stored.ownership(), actor(context));
    final boolean managesGlobal = AuthorizationUtils.canManageGlobalSearchTemplates(context);
    return SearchTemplateWriteRules.canUpdate(storedType, owner, managesGlobal)
        && (newType == null
            || SearchTemplateWriteRules.canChangeType(storedType, newType, owner, managesGlobal));
  }

  /**
   * Parses the urn of a search template to write.
   *
   * @throws IllegalArgumentException if {@code urnString} is not a urn
   * @throws ValidationException if it is the urn of another entity type
   */
  @Nonnull
  public static Urn requireSearchTemplateUrn(@Nullable String urnString) {
    final Urn urn = UrnUtils.requireUrn(urnString);
    if (!SEARCH_TEMPLATE_ENTITY_NAME.equals(urn.getEntityType())) {
      throw new ValidationException(String.format("%s is not a search template urn.", urn));
    }
    return urn;
  }

  /** Parses the {@code searchTemplateProperties} aspect from its JSON form. */
  @Nonnull
  public static SearchTemplateProperties parseProperties(@Nonnull String json) {
    try {
      return RecordUtils.toRecordTemplate(SearchTemplateProperties.class, json);
    } catch (RuntimeException e) {
      throw new ValidationException(
          "Search template properties must be a JSON object of the searchTemplateProperties aspect.",
          e);
    }
  }

  @Nonnull
  public static SearchTemplateType mapType(
      @Nonnull com.linkedin.datahub.graphql.generated.SearchTemplateType type) {
    return SearchTemplateType.valueOf(type.name());
  }

  private record StoredTemplate(
      @Nonnull SearchTemplateProperties properties, @Nullable Ownership ownership) {}

  @Nonnull
  private static StoredTemplate load(
      @Nonnull OperationContext systemOperationContext,
      @Nonnull SearchTemplateService service,
      @Nonnull Urn urn) {
    Objects.requireNonNull(systemOperationContext, "systemOperationContext must not be null");
    Objects.requireNonNull(service, "service must not be null");
    Objects.requireNonNull(urn, "urn must not be null");
    final SearchTemplateProperties properties =
        service.getSearchTemplateProperties(systemOperationContext, urn);
    if (properties == null) {
      throw new IllegalArgumentException(
          String.format(
              "Failed to modify search template. Search template with urn %s does not exist.",
              urn));
    }
    return new StoredTemplate(
        properties, service.getSearchTemplateOwnership(systemOperationContext, urn));
  }

  @Nonnull
  private static Urn actor(@Nonnull QueryContext context) {
    return UrnUtils.getUrn(context.getActorUrn());
  }
}
