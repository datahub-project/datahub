package com.linkedin.metadata.service;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.IncidentsSummary;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.SetMode;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.incident.IncidentAssigneeArray;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.incident.IncidentSource;
import com.linkedin.incident.IncidentState;
import com.linkedin.incident.IncidentStatus;
import com.linkedin.incident.IncidentType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.patch.builder.IncidentInfoPatchBuilder;
import com.linkedin.metadata.entity.AspectUtils;
import com.linkedin.metadata.key.IncidentKey;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class IncidentService extends BaseService {

  public IncidentService(@Nonnull final SystemEntityClient entityClient) {
    super(entityClient);
  }

  /**
   * Returns an instance of {@link IncidentInfo} for the specified Incident urn, or null if one
   * cannot be found.
   *
   * @param incidentUrn the urn of the Incident
   * @return an instance of {@link IncidentInfo} for the Incident, null if it does not exist.
   */
  @Nullable
  public IncidentInfo getIncidentInfo(
      @Nonnull OperationContext opContext, @Nonnull final Urn incidentUrn) {
    Objects.requireNonNull(incidentUrn, "incidentUrn must not be null");
    final EntityResponse response = getIncidentEntityResponse(opContext, incidentUrn);
    if (response != null
        && response.getAspects().containsKey(Constants.INCIDENT_INFO_ASPECT_NAME)) {
      return new IncidentInfo(
          response.getAspects().get(Constants.INCIDENT_INFO_ASPECT_NAME).getValue().data());
    }
    // No aspect found
    return null;
  }

  /**
   * Returns an instance of {@link IncidentsSummary} for the specified Entity urn, or null if one
   * cannot be found.
   *
   * @param entityUrn the urn of the entity to retrieve the summary for
   * @return an instance of {@link IncidentsSummary} for the Entity, null if it does not exist.
   */
  @Nullable
  public IncidentsSummary getIncidentsSummary(
      @Nonnull OperationContext opContext, @Nonnull final Urn entityUrn) {
    final IncidentsSummaryWithRun summary = getIncidentsSummaryWithRun(opContext, entityUrn);
    return summary == null ? null : summary.summary();
  }

  /**
   * Produces a Metadata Change Proposal to update the IncidentsSummary aspect for a given entity.
   */
  public void updateIncidentsSummary(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn entityUrn,
      @Nonnull final IncidentsSummary newSummary)
      throws Exception {
    updateIncidentsSummary(opContext, entityUrn, newSummary, null);
  }

  /**
   * As {@link #updateIncidentsSummary(OperationContext, Urn, IncidentsSummary)}, written under
   * {@code runId} when it is not null. The summary is derived from incidents, so a write caused by
   * an ingestion run belongs to that run: rolling the run back reverts it, and a hard rollback can
   * delete the entity instead of keeping it as written by someone else.
   */
  public void updateIncidentsSummary(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn entityUrn,
      @Nonnull final IncidentsSummary newSummary,
      @Nullable final String runId)
      throws Exception {
    Objects.requireNonNull(entityUrn, "entityUrn must not be null");
    Objects.requireNonNull(newSummary, "newSummary must not be null");
    final MetadataChangeProposal proposal =
        AspectUtils.buildMetadataChangeProposal(
            entityUrn, Constants.INCIDENTS_SUMMARY_ASPECT_NAME, newSummary);
    if (runId != null) {
      proposal.setSystemMetadata(SystemMetadataUtils.createDefaultSystemMetadata(runId));
    }
    this.entityClient.ingestProposal(opContext, proposal, false);
  }

  /**
   * An entity's incidents summary and the ingestion run that last wrote it, null when the summary
   * was not written by a run.
   */
  public record IncidentsSummaryWithRun(
      @Nonnull IncidentsSummary summary, @Nullable String runId) {}

  /**
   * The entity's incidents summary with the run that last wrote it, read together so both come from
   * the same version; null if the entity has no summary.
   */
  @Nullable
  public IncidentsSummaryWithRun getIncidentsSummaryWithRun(
      @Nonnull OperationContext opContext, @Nonnull final Urn entityUrn) {
    Objects.requireNonNull(entityUrn, "entityUrn must not be null");
    final EntityResponse response = getIncidentsSummaryResponse(opContext, entityUrn);
    if (response == null
        || !response.getAspects().containsKey(Constants.INCIDENTS_SUMMARY_ASPECT_NAME)) {
      return null;
    }
    final EnvelopedAspect aspect =
        response.getAspects().get(Constants.INCIDENTS_SUMMARY_ASPECT_NAME);
    return new IncidentsSummaryWithRun(
        new IncidentsSummary(aspect.getValue().data()),
        SystemMetadataUtils.runIdOf(aspect.getSystemMetadata()));
  }

  /**
   * The run that last wrote each incident's info, read in one batch. Incidents with no info, or
   * whose info was not written by a run, are absent from the result.
   *
   * @throws Exception when the read fails, so callers can tell a failure from "no run"
   */
  @Nonnull
  public Map<Urn, String> getIncidentInfoRunIds(
      @Nonnull OperationContext opContext, @Nonnull final Set<Urn> incidentUrns) throws Exception {
    if (incidentUrns.isEmpty()) {
      return Map.of();
    }
    final Map<Urn, EntityResponse> responses =
        this.entityClient.batchGetV2(
            opContext,
            Constants.INCIDENT_ENTITY_NAME,
            incidentUrns,
            ImmutableSet.of(Constants.INCIDENT_INFO_ASPECT_NAME));
    final Map<Urn, String> runIds = new HashMap<>();
    responses.forEach(
        (urn, response) -> {
          final EnvelopedAspect info =
              response.getAspects().get(Constants.INCIDENT_INFO_ASPECT_NAME);
          final String runId =
              info == null ? null : SystemMetadataUtils.runIdOf(info.getSystemMetadata());
          if (runId != null) {
            runIds.put(urn, runId);
          }
        });
    return runIds;
  }

  /**
   * Applies a partial update to an incident without reading or rewriting the full aspect.
   *
   * <p>Fields that are null in {@code update} are omitted from the JSON Patch and therefore remain
   * unchanged. The aspect patch processor applies all supplied field operations atomically. Status
   * is patched at the sub-field level so a partial status update cannot wipe an unrelated stage or
   * message set by a previous call.
   */
  public void updateIncident(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn incidentUrn,
      @Nonnull final IncidentInfoPatch update)
      throws Exception {
    Objects.requireNonNull(incidentUrn, "incidentUrn must not be null");
    Objects.requireNonNull(update, "update must not be null");
    if (update.isEmpty()) {
      return;
    }

    IncidentInfoPatchBuilder patchBuilder = new IncidentInfoPatchBuilder().urn(incidentUrn);
    if (update.getTitle() != null) {
      patchBuilder.setTitle(update.getTitle());
    }
    if (update.getDescription() != null) {
      patchBuilder.setDescription(update.getDescription());
    }
    if (update.getStartedAt() != null) {
      patchBuilder.setStartedAt(update.getStartedAt());
    }
    if (update.getStatus() != null) {
      final IncidentStatus status = update.getStatus();
      patchBuilder.setStatusState(status.getState());
      if (status.hasStage()) {
        patchBuilder.setStatusStage(status.getStage());
      }
      if (status.hasMessage()) {
        patchBuilder.setStatusMessage(status.getMessage());
      }
      if (status.hasLastUpdated()) {
        patchBuilder.setStatusLastUpdated(status.getLastUpdated());
      }
    }
    if (update.getPriority() != null) {
      patchBuilder.setPriority(update.getPriority());
    }
    if (update.getEntities() != null) {
      patchBuilder.setEntities(update.getEntities());
    }
    if (update.getAssignees() != null) {
      patchBuilder.setAssignees(update.getAssignees());
    }

    this.entityClient.ingestProposal(opContext, patchBuilder.build(), false);
  }

  /**
   * Applies the editor's complete field snapshot as a JSON Patch, without reading or rewriting the
   * full aspect. Nullable editor fields that are null in {@code upsert} are explicitly cleared
   * (PATCH remove); fields the editor does not own (type, customType, source, created, startedAt)
   * are never targeted and therefore survive untouched.
   */
  public void upsertIncident(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn incidentUrn,
      @Nonnull final IncidentInfoUpsert upsert)
      throws Exception {
    Objects.requireNonNull(incidentUrn, "incidentUrn must not be null");
    Objects.requireNonNull(upsert, "upsert must not be null");
    if (upsert.getStatus() == null) {
      throw new IllegalArgumentException("Incident status is required for upsert");
    }
    if (upsert.getEntities() == null || upsert.getEntities().isEmpty()) {
      throw new IllegalArgumentException("Incident resources cannot be empty for upsert");
    }

    IncidentInfoPatchBuilder patchBuilder = new IncidentInfoPatchBuilder().urn(incidentUrn);
    if (upsert.getTitle() != null) {
      patchBuilder.setTitle(upsert.getTitle());
    } else {
      patchBuilder.clearTitle();
    }
    if (upsert.getDescription() != null) {
      patchBuilder.setDescription(upsert.getDescription());
    } else {
      patchBuilder.clearDescription();
    }
    patchBuilder.setStatus(upsert.getStatus());
    if (upsert.getPriority() != null) {
      patchBuilder.setPriority(upsert.getPriority());
    } else {
      patchBuilder.clearPriority();
    }
    patchBuilder.setEntities(upsert.getEntities());
    patchBuilder.setAssignees(
        upsert.getAssignees() == null ? new IncidentAssigneeArray() : upsert.getAssignees());

    this.entityClient.ingestProposal(opContext, patchBuilder.build(), false);
  }

  /** Deletes an incident with a given URN */
  public void deleteIncident(@Nonnull OperationContext opContext, @Nonnull final Urn incidentUrn)
      throws Exception {
    Objects.requireNonNull(incidentUrn, "incidentUrn must not be null");
    final var references = this.entityClient.deleteReferencesThenEntity(opContext, incidentUrn);
    references.run();
  }

  /** Updates an existing incident's status. */
  public Urn raiseIncident(
      @Nonnull OperationContext opContext,
      @Nonnull final IncidentType type,
      @Nullable final String customType,
      @Nullable final Integer priority,
      @Nullable final String title,
      @Nullable final String description,
      @Nonnull final List<Urn> entityUrns,
      @Nullable final IncidentSource source,
      @Nonnull final Urn actor,
      @Nullable final String message)
      throws Exception {
    Objects.requireNonNull(type, "type must not be null");
    Objects.requireNonNull(entityUrns, "entityUrns must not be null");
    Objects.requireNonNull(actor, "actor must not be null");

    final IncidentKey key = new IncidentKey();
    final String id = UUID.randomUUID().toString();
    key.setId(id);
    final Urn urn = EntityKeyUtils.convertEntityKeyToUrn(key, Constants.INCIDENT_ENTITY_NAME);

    final IncidentInfo newInfo = new IncidentInfo();
    newInfo.setType(type);
    newInfo.setCustomType(customType, SetMode.IGNORE_NULL);
    newInfo.setPriority(priority, SetMode.IGNORE_NULL);
    newInfo.setTitle(title, SetMode.IGNORE_NULL);
    newInfo.setDescription(description, SetMode.IGNORE_NULL);
    newInfo.setEntities(new UrnArray(entityUrns));
    newInfo.setSource(source, SetMode.IGNORE_NULL);
    newInfo.setStatus(
        new IncidentStatus()
            .setState(IncidentState.ACTIVE)
            .setMessage(message, SetMode.IGNORE_NULL)
            .setLastUpdated(new AuditStamp().setActor(actor).setTime(System.currentTimeMillis())));
    newInfo.setCreated(new AuditStamp().setActor(actor).setTime(System.currentTimeMillis()));
    this.entityClient.ingestProposal(
        opContext,
        AspectUtils.buildMetadataChangeProposal(urn, Constants.INCIDENT_INFO_ASPECT_NAME, newInfo),
        false);
    return urn;
  }

  /** Updates an existing incident's status. */
  public void updateIncidentStatus(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final IncidentState state,
      @Nonnull final Urn actor,
      @Nullable final String message)
      throws Exception {
    Objects.requireNonNull(urn, "urn must not be null");
    Objects.requireNonNull(state, "state must not be null");
    Objects.requireNonNull(actor, "actor must not be null");
    final IncidentInfo existingInfo = getIncidentInfo(opContext, urn);
    if (existingInfo != null) {
      final IncidentStatus newStatus =
          new IncidentStatus()
              .setState(state)
              .setLastUpdated(new AuditStamp().setActor(actor).setTime(System.currentTimeMillis()))
              .setMessage(message, SetMode.IGNORE_NULL);
      existingInfo.setStatus(newStatus);
      this.entityClient.ingestProposal(
          opContext,
          AspectUtils.buildMetadataChangeProposal(
              urn, Constants.INCIDENT_INFO_ASPECT_NAME, existingInfo),
          false);
    } else {
      throw new IllegalArgumentException(
          String.format("Failed to find incident with urn %s. Incident may not exist!", urn));
    }
  }

  /**
   * Returns an instance of {@link EntityResponse} for the specified View urn, or null if one cannot
   * be found.
   *
   * @param incidentUrn the urn of the View
   * @param authentication the authentication to use
   * @return an instance of {@link EntityResponse} for the View, null if it does not exist.
   */
  @Nullable
  private EntityResponse getIncidentEntityResponse(
      @Nonnull OperationContext opContext, @Nonnull final Urn incidentUrn) {
    Objects.requireNonNull(incidentUrn, "incidentUrn must not be null");
    Objects.requireNonNull(opContext.getSessionAuthentication(), "authentication must not be null");
    try {
      return this.entityClient.getV2(
          opContext,
          Constants.INCIDENT_ENTITY_NAME,
          incidentUrn,
          ImmutableSet.of(Constants.INCIDENT_INFO_ASPECT_NAME));
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to retrieve Incident with urn %s", incidentUrn), e);
    }
  }

  /**
   * Returns an instance of {@link EntityResponse} for the specified Entity urn containing the
   * incidents summary aspect or null if one cannot be found.
   *
   * @param entityUrn the urn of the Entity for which to fetch incident summary
   * @param authentication the authentication to use
   * @return an instance of {@link EntityResponse} for the View, null if it does not exist.
   */
  @Nullable
  private EntityResponse getIncidentsSummaryResponse(
      @Nonnull OperationContext opContext, @Nonnull final Urn entityUrn) {
    Objects.requireNonNull(entityUrn, "entityUrn must not be null");
    Objects.requireNonNull(opContext.getSessionAuthentication(), "authentication must not be null");
    try {
      return this.entityClient.getV2(
          opContext,
          entityUrn.getEntityType(),
          entityUrn,
          ImmutableSet.of(Constants.INCIDENTS_SUMMARY_ASPECT_NAME));
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to retrieve Incident Summary for entity with urn %s", entityUrn),
          e);
    }
  }
}
