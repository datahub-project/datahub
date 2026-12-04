package com.linkedin.datahub.graphql.resolvers.datacontract;

import com.datahub.authorization.ConjunctivePrivilegeGroup;
import com.datahub.authorization.DisjunctivePrivilegeGroup;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.EntityRelationship;
import com.linkedin.common.EntityRelationships;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.datacontract.DataContractState;
import com.linkedin.datacontract.DataContractStatus;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.r2.RemoteInvocationException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class DataContractUtils {

  static final String CONTRACT_FOR_RELATIONSHIP = "ContractFor";
  static final int CONTRACT_PAGE_SIZE = 100;

  public static boolean canEditDataContract(@Nonnull QueryContext context, Urn entityUrn) {
    final DisjunctivePrivilegeGroup orPrivilegeGroups =
        new DisjunctivePrivilegeGroup(
            ImmutableList.of(
                AuthorizationUtils.ALL_PRIVILEGES_GROUP,
                new ConjunctivePrivilegeGroup(
                    ImmutableList.of(
                        PoliciesConfig.EDIT_ENTITY_DATA_CONTRACT_PRIVILEGE.getType()))));

    return AuthorizationUtils.isAuthorized(
        context, entityUrn.getEntityType(), entityUrn.toString(), orPrivilegeGroups);
  }

  /**
   * The contract an entity is shown with, and that edits go to. An entity can have several, for
   * example a deprecated contract next to its active replacement: soft-deleted ones are skipped,
   * and the most current state wins (active, then deprecated, then pending, then none), the first
   * found on a tie.
   */
  @Nullable
  public static EntityResponse selectContract(
      @Nonnull final QueryContext context,
      @Nonnull final EntityClient entityClient,
      @Nonnull final GraphClient graphClient,
      @Nonnull final String entityUrn)
      throws URISyntaxException, RemoteInvocationException {
    final Set<Urn> contractUrns = new LinkedHashSet<>();
    int start = 0;
    while (true) {
      final EntityRelationships page =
          graphClient.getRelatedEntities(
              entityUrn,
              ImmutableSet.of(CONTRACT_FOR_RELATIONSHIP),
              RelationshipDirection.INCOMING,
              start,
              CONTRACT_PAGE_SIZE,
              context.getActorUrn());
      page.getRelationships().stream()
          .map(EntityRelationship::getEntity)
          .forEach(contractUrns::add);
      start += page.getRelationships().size();
      if (page.getRelationships().isEmpty() || start >= page.getTotal()) {
        break;
      }
    }
    if (contractUrns.isEmpty()) {
      return null;
    }

    final Map<Urn, EntityResponse> entities =
        entityClient.batchGetV2(
            context.getOperationContext(), Constants.DATA_CONTRACT_ENTITY_NAME, contractUrns, null);
    final List<EntityResponse> contracts = new ArrayList<>();
    for (final Urn urn : contractUrns) {
      final EntityResponse response = entities.get(urn);
      if (response != null && !isSoftDeleted(response)) {
        contracts.add(response);
      }
    }
    if (contracts.size() > 1) {
      log.warn(
          "Found {} contracts for entity {}; using the one in the most current state.",
          contracts.size(),
          entityUrn);
    }
    return contracts.stream()
        .min(Comparator.comparingInt(DataContractUtils::statePreference))
        .orElse(null);
  }

  private static boolean isSoftDeleted(final EntityResponse response) {
    final EnvelopedAspect status = response.getAspects().get(Constants.STATUS_ASPECT_NAME);
    return status != null && new Status(status.getValue().data()).isRemoved();
  }

  private static int statePreference(final EntityResponse response) {
    final EnvelopedAspect status =
        response.getAspects().get(Constants.DATA_CONTRACT_STATUS_ASPECT_NAME);
    if (status == null) {
      return 3;
    }
    final DataContractState state = new DataContractStatus(status.getValue().data()).getState();
    if (state == DataContractState.ACTIVE) {
      return 0;
    }
    return state == DataContractState.DEPRECATED ? 1 : 2;
  }

  private DataContractUtils() {}
}
