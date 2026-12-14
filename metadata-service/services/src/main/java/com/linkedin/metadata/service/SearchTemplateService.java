package com.linkedin.metadata.service;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.AspectUtils;
import com.linkedin.metadata.key.SearchTemplateKey;
import com.linkedin.metadata.service.util.OwnerServiceUtils;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateType;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Create, update, and delete search templates, as {@link ViewService} does for Views.
 *
 * <p>No authorization is performed here. Callers decide who may write with {@link
 * SearchTemplateWriteRules}; {@code SearchTemplateValidator} enforces the same rules on every write
 * and rejects writes that would break a referrer.
 */
@Slf4j
public class SearchTemplateService extends BaseService {

  public SearchTemplateService(@Nonnull SystemEntityClient entityClient) {
    super(entityClient);
  }

  /**
   * Creates a search template owned by the acting user. The id is generated so a caller cannot pick
   * a shipped template's id. The properties and the ownership are written in one batch so they are
   * validated together.
   *
   * @throws IllegalArgumentException if {@code body} already carries a different type
   * @return the urn of the new template
   */
  @Nonnull
  public Urn createSearchTemplate(
      @Nonnull OperationContext opContext,
      @Nonnull SearchTemplateType type,
      @Nonnull SearchTemplateProperties body) {
    Objects.requireNonNull(type, "type must not be null");
    Objects.requireNonNull(body, "body must not be null");
    Objects.requireNonNull(opContext.getSessionAuthentication(), "authentication must not be null");
    requireMatchingType(body, type);

    final SearchTemplateKey key = new SearchTemplateKey().setId(UUID.randomUUID().toString());
    final Urn urn =
        EntityKeyUtils.convertEntityKeyToUrn(key, Constants.SEARCH_TEMPLATE_ENTITY_NAME);
    final Urn actor = UrnUtils.getUrn(opContext.getSessionAuthentication().getActor().toUrnStr());

    final SearchTemplateProperties properties = copy(body).setType(type);
    final Ownership ownership =
        new Ownership()
            .setOwners(
                new OwnerArray(
                    new Owner()
                        .setOwner(actor)
                        .setType(OwnershipType.TECHNICAL_OWNER)
                        .setTypeUrn(
                            OwnerServiceUtils.mapOwnershipTypeToEntity(
                                OwnershipType.TECHNICAL_OWNER.name()))))
            .setLastModified(new AuditStamp().setActor(actor).setTime(System.currentTimeMillis()));

    try {
      this.entityClient.batchIngestProposals(
          opContext,
          List.of(
              AspectUtils.buildMetadataChangeProposal(
                  urn, Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, properties),
              AspectUtils.buildMetadataChangeProposal(
                  urn, Constants.OWNERSHIP_ASPECT_NAME, ownership)),
          false);
      return urn;
    } catch (Exception e) {
      throw new RuntimeException("Failed to create search template", e);
    }
  }

  /**
   * Replaces the properties of an existing search template with {@code body}. The stored type is
   * kept unless {@code newType} is given. Ownership is not changed.
   *
   * @throws IllegalArgumentException if the template does not exist, or {@code body} carries a type
   *     other than the resulting one
   */
  public void updateSearchTemplate(
      @Nonnull OperationContext opContext,
      @Nonnull Urn urn,
      @Nonnull SearchTemplateProperties body,
      @Nullable SearchTemplateType newType) {
    Objects.requireNonNull(urn, "urn must not be null");
    Objects.requireNonNull(body, "body must not be null");

    final SearchTemplateProperties existing = getSearchTemplateProperties(opContext, urn);
    if (existing == null) {
      throw new IllegalArgumentException(
          String.format(
              "Failed to update search template. Search template with urn %s does not exist.",
              urn));
    }
    final SearchTemplateType type =
        newType != null ? newType : SearchTemplateWriteRules.effectiveType(existing);
    requireMatchingType(body, type);

    final SearchTemplateProperties properties = copy(body).setType(type);
    try {
      this.entityClient.ingestProposal(
          opContext,
          AspectUtils.buildMetadataChangeProposal(
              urn, Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, properties),
          false);
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to update search template with urn %s", urn), e);
    }
  }

  /**
   * Hard deletes a search template and the references to it, as {@link ViewService#deleteView}
   * does. No exception is thrown when the template does not exist.
   */
  public void deleteSearchTemplate(@Nonnull OperationContext opContext, @Nonnull Urn urn) {
    try {
      final var references =
          this.entityClient.deleteReferencesThenEntity(
              opContext, Objects.requireNonNull(urn, "urn must not be null"));

      // The entity is already gone. This removes the remaining references.
      CompletableFuture.runAsync(
          () -> {
            try {
              references.run();
            } catch (Exception e) {
              log.error(
                  "Caught exception while attempting to clear all entity references for search template with urn {}",
                  urn,
                  e);
            }
          });
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to delete search template with urn %s", urn), e);
    }
  }

  /** The stored properties of a search template, or null if it does not exist. */
  @Nullable
  public SearchTemplateProperties getSearchTemplateProperties(
      @Nonnull OperationContext opContext, @Nonnull Urn urn) {
    final EntityResponse response =
        getEntityResponse(opContext, urn, Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME);
    if (response != null
        && response.getAspects().containsKey(Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME)) {
      return new SearchTemplateProperties(
          response
              .getAspects()
              .get(Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME)
              .getValue()
              .data());
    }
    return null;
  }

  /** The stored ownership of a search template, or null if it has none. */
  @Nullable
  public Ownership getSearchTemplateOwnership(
      @Nonnull OperationContext opContext, @Nonnull Urn urn) {
    final EntityResponse response =
        getEntityResponse(opContext, urn, Constants.OWNERSHIP_ASPECT_NAME);
    if (response != null && response.getAspects().containsKey(Constants.OWNERSHIP_ASPECT_NAME)) {
      return new Ownership(
          response.getAspects().get(Constants.OWNERSHIP_ASPECT_NAME).getValue().data());
    }
    return null;
  }

  @Nullable
  private EntityResponse getEntityResponse(
      @Nonnull OperationContext opContext, @Nonnull Urn urn, @Nonnull String aspectName) {
    Objects.requireNonNull(urn, "urn must not be null");
    try {
      // Uncached read: these values decide who may write the template.
      return this.entityClient.getV2(
          opContext, Constants.SEARCH_TEMPLATE_ENTITY_NAME, urn, ImmutableSet.of(aspectName));
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to retrieve search template with urn %s", urn), e);
    }
  }

  private static void requireMatchingType(
      @Nonnull SearchTemplateProperties body, @Nonnull SearchTemplateType type) {
    if (body.hasType() && body.getType() != type) {
      throw new IllegalArgumentException(
          String.format(
              "Search template properties carry type %s, but the template type is %s.",
              body.getType(), type));
    }
  }

  @Nonnull
  private static SearchTemplateProperties copy(@Nonnull SearchTemplateProperties body) {
    try {
      return body.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException("Failed to copy search template properties", e);
    }
  }
}
