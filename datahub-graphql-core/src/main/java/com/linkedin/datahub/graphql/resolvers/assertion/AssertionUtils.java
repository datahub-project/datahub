package com.linkedin.datahub.graphql.resolvers.assertion;

import com.datahub.authorization.ConjunctivePrivilegeGroup;
import com.datahub.authorization.DisjunctivePrivilegeGroup;
import com.google.common.collect.ImmutableList;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.service.AssertionService;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.Set;

public class AssertionUtils {
  public static boolean isAuthorizedToEditAssertionFromAssertee(
      final QueryContext context, final Urn asserteeUrn) {
    final DisjunctivePrivilegeGroup orPrivilegeGroups =
        new DisjunctivePrivilegeGroup(
            ImmutableList.of(
                AuthorizationUtils.ALL_PRIVILEGES_GROUP,
                new ConjunctivePrivilegeGroup(
                    ImmutableList.of(PoliciesConfig.EDIT_ENTITY_ASSERTIONS_PRIVILEGE.getType()))));
    return AuthorizationUtils.isAuthorized(
        context, asserteeUrn.getEntityType(), asserteeUrn.toString(), orPrivilegeGroups);
  }

  /**
   * Whether {@code urn} is an assertion the actor may edit through its stored assertee ({@code
   * entityUrn}, else the entity its type selects), with Edit Entity or Edit Assertions. False for
   * other entity types and for an assertion with no assertee: there is nothing to authorize
   * against.
   */
  public static boolean isAuthorizedToEditAssertionViaAssertee(
      final QueryContext context, final Urn urn, final EntityClient entityClient) throws Exception {
    if (!Constants.ASSERTION_ENTITY_NAME.equals(urn.getEntityType())) {
      return false;
    }
    final EntityResponse response =
        entityClient.getV2(
            context.getOperationContext().withReadPreference(ReadPreference.PRIMARY),
            Constants.ASSERTION_ENTITY_NAME,
            urn,
            Set.of(Constants.ASSERTION_INFO_ASPECT_NAME));
    if (response == null
        || response.getAspects() == null
        || !response.getAspects().containsKey(Constants.ASSERTION_INFO_ASPECT_NAME)) {
      return false;
    }
    final Urn asserteeUrn =
        AssertionService.getAsserteeUrn(
            new AssertionInfo(
                response.getAspects().get(Constants.ASSERTION_INFO_ASPECT_NAME).getValue().data()));
    return asserteeUrn != null && isAuthorizedToEditAssertionFromAssertee(context, asserteeUrn);
  }
}
