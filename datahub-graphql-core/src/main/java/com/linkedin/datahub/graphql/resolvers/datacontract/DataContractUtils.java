package com.linkedin.datahub.graphql.resolvers.datacontract;

import com.datahub.authorization.ConjunctivePrivilegeGroup;
import com.datahub.authorization.DisjunctivePrivilegeGroup;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.EntityRelationship;
import com.linkedin.common.EntityRelationships;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.GetMode;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class DataContractUtils {

  static final String CONTRACT_FOR_RELATIONSHIP = "ContractFor";
  static final int CONTRACT_PAGE_SIZE = 100;

  /** A retired contract: kept for its history, never the one an entity is shown with. */
  static final Urn ARCHIVED_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:ARCHIVED");

  static final Urn PUBLISHED_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:PUBLISHED");
  static final Urn DEPRECATED_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:DEPRECATED");

  /** What the soft-delete check and DataContractMapper read. */
  static final Set<String> CONTRACT_ASPECTS =
      ImmutableSet.of(
          Constants.STATUS_ASPECT_NAME,
          Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME,
          Constants.DATA_CONTRACT_STATUS_ASPECT_NAME,
          Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);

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
   * The contract an entity is shown with, of its contracts that exist and are neither soft-deleted
   * nor archived. A soft-deleted or archived contract keeps its ContractFor relationship, and so
   * can one deleted outright, so without the checks any of them can hide the live contract.
   *
   * <p>An entity can have several, for example a deprecated contract next to its replacement, so
   * the most current one wins: an active contract before a pending one, and within each, no
   * lifecycle stage (or Published) before Deprecated before any other stage, such as Draft or In
   * Review. The graph returns relationships in no set order, so ties go to the first by urn.
   */
  @Nullable
  public static EntityResponse selectContract(
      @Nonnull final QueryContext context,
      @Nonnull final EntityClient entityClient,
      @Nonnull final GraphClient graphClient,
      @Nonnull final String entityUrn)
      throws URISyntaxException, RemoteInvocationException {
    final Set<Urn> contractUrns = new TreeSet<>(Comparator.comparing(Urn::toString));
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
            context.getOperationContext(),
            Constants.DATA_CONTRACT_ENTITY_NAME,
            contractUrns,
            CONTRACT_ASPECTS,
            false);
    final List<EntityResponse> contracts = new ArrayList<>();
    for (final Urn urn : contractUrns) {
      final EntityResponse response = entities.get(urn);
      if (response == null
          || !response.getAspects().containsKey(Constants.DATA_CONTRACT_PROPERTIES_ASPECT_NAME)) {
        log.warn(
            "Skipping contract {} related to entity {}: it has no properties (deleted, or never"
                + " fully written).",
            urn,
            entityUrn);
      } else if (!isRemovedOrArchived(response)) {
        contracts.add(response);
      }
    }
    // Stable sort: equally current contracts keep their urn order.
    contracts.sort(Comparator.comparingInt(DataContractUtils::preference));
    if (contracts.size() > 1) {
      log.warn(
          "Found {} contracts for entity {}; using the most current, {}.",
          contracts.size(),
          entityUrn,
          contracts.get(0).getUrn());
    }
    return contracts.isEmpty() ? null : contracts.get(0);
  }

  private static boolean isRemovedOrArchived(final EntityResponse response) {
    final Status status = status(response);
    return status != null
        && (status.isRemoved() || ARCHIVED_STAGE.equals(status.getLifecycleStage()));
  }

  /**
   * Lower is more current: the state first, then the lifecycle stage. Only the built-in stages are
   * recognised here and in {@link #isRemovedOrArchived}: an operator-defined stage ranks after
   * Published and Deprecated, level with Draft and In Review, and is never skipped.
   */
  private static int preference(final EntityResponse response) {
    final EnvelopedAspect contractStatus =
        response.getAspects().get(Constants.DATA_CONTRACT_STATUS_ASPECT_NAME);
    final boolean active =
        contractStatus != null
            && new DataContractStatus(contractStatus.getValue().data()).getState(GetMode.NULL)
                == DataContractState.ACTIVE;
    final Status status = status(response);
    final Urn stage = status == null ? null : status.getLifecycleStage();
    final int stageRank;
    if (stage == null || PUBLISHED_STAGE.equals(stage)) {
      stageRank = 0;
    } else if (DEPRECATED_STAGE.equals(stage)) {
      stageRank = 1;
    } else {
      stageRank = 2;
    }
    return (active ? 0 : 3) + stageRank;
  }

  @Nullable
  private static Status status(final EntityResponse response) {
    final EnvelopedAspect status = response.getAspects().get(Constants.STATUS_ASPECT_NAME);
    return status == null ? null : new Status(status.getValue().data());
  }

  private DataContractUtils() {}
}
