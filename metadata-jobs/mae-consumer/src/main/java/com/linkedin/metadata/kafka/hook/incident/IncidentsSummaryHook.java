package com.linkedin.metadata.kafka.hook.incident;

import static com.linkedin.metadata.Constants.*;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.IncidentSummaryDetails;
import com.linkedin.common.IncidentSummaryDetailsArray;
import com.linkedin.common.IncidentsSummary;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.gms.factory.auth.SystemAuthenticationFactory;
import com.linkedin.gms.factory.entityregistry.EntityRegistryFactory;
import com.linkedin.gms.factory.incident.IncidentServiceFactory;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.incident.IncidentState;
import com.linkedin.incident.IncidentStatus;
import com.linkedin.incident.IncidentType;
import com.linkedin.metadata.kafka.hook.HookUtils;
import com.linkedin.metadata.kafka.hook.MetadataChangeLogHook;
import com.linkedin.metadata.service.IncidentService;
import com.linkedin.metadata.service.IncidentsSummaryUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.mxe.MetadataChangeLog;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Import;
import org.springframework.stereotype.Component;

/**
 * This hook is responsible for maintaining the IncidentsSummary.pdl aspect of entities on which
 * Incidents may be raised. It handles both incident updates and incident soft deletions to ensure
 * that this aspect reflects the latest state of the incident.
 *
 * <p>Hard deletes of incidents are not handled within this hook because the expectation is that
 * deleteReferences will be invoked to clean up references.
 */
@Slf4j
@Component
@Import({
  EntityRegistryFactory.class,
  IncidentServiceFactory.class,
  SystemAuthenticationFactory.class
})
public class IncidentsSummaryHook implements MetadataChangeLogHook {

  private static final Set<ChangeType> SUPPORTED_UPDATE_TYPES =
      ImmutableSet.of(
          ChangeType.UPSERT, ChangeType.CREATE, ChangeType.CREATE_ENTITY, ChangeType.RESTATE);
  private static final Set<String> SUPPORTED_UPDATE_ASPECTS =
      ImmutableSet.of(INCIDENT_INFO_ASPECT_NAME, STATUS_ASPECT_NAME);
  private static final UnknownDataGuard RETIRED_TARGETS =
      UnknownDataGuard.forSite(IncidentsSummaryHook.class, "incidents summary update of");

  private final IncidentService incidentService;
  private final boolean isEnabled;
  @Getter private final String consumerGroupSuffix;

  /** Max number of incidents to allow in incident summary, limited to prevent HTTP errors */
  private final int maxIncidentHistory;

  @Autowired
  public IncidentsSummaryHook(
      @Nonnull final IncidentService incidentService,
      @Nonnull @Value("${incidents.hook.enabled}") Boolean isEnabled,
      @Nonnull @Value("${incidents.hook.maxIncidentHistory}") Integer maxIncidentHistory,
      @Nonnull @Value("${incidents.hook.consumerGroupSuffix}") String consumerGroupSuffix) {
    this.incidentService = Objects.requireNonNull(incidentService, "incidentService is required");
    this.isEnabled = isEnabled;
    this.maxIncidentHistory = maxIncidentHistory;
    this.consumerGroupSuffix = consumerGroupSuffix;
  }

  @VisibleForTesting
  public IncidentsSummaryHook(
      @Nonnull final IncidentService incidentService,
      @Nonnull Boolean isEnabled,
      @Nonnull Integer maxIncidentHistory) {
    this(incidentService, isEnabled, maxIncidentHistory, "");
  }

  @Override
  public IncidentsSummaryHook init(@Nonnull OperationContext systemOperationContext) {
    return this;
  }

  @Override
  public boolean isEnabled() {
    return isEnabled;
  }

  @Override
  public void invoke(
      @Nonnull OperationContext operationContext, @Nonnull final MetadataChangeLog event)
      throws Exception {
    if (isEnabled && isEligibleForProcessing(event)) {
      log.debug("Urn {} received by Incident Summary Hook.", event.getEntityUrn());
      final Urn urn = HookUtils.getUrnFromEvent(event, operationContext.getEntityRegistry());
      // Handle the deletion case.
      if (isIncidentSoftDeleted(event)) {
        handleIncidentSoftDeleted(operationContext, urn);
      } else if (isIncidentUpdate(event)) {
        handleIncidentUpdated(operationContext, event, urn);
      }
    }
  }

  /**
   * Handles an incident deletion by removing the incident from either resolved or active incidents.
   */
  private void handleIncidentSoftDeleted(
      @Nonnull OperationContext operationContext, @Nonnull final Urn incidentUrn) {
    // 1. Fetch incident info.
    IncidentInfo incidentInfo = incidentService.getIncidentInfo(operationContext, incidentUrn);

    // 2. Retrieve associated urns.
    if (incidentInfo != null) {
      final List<Urn> incidentEntities = incidentInfo.getEntities();

      // 3. For each urn, resolve the entity incidents aspect and remove from active and resolved
      // incidents.
      for (Urn entityUrn : incidentEntities) {
        removeIncidentFromSummary(operationContext, incidentUrn, entityUrn);
      }
    } else {
      log.warn(
          String.format(
              "Failed to find incidentInfo aspect for incident with urn %s. Skipping updating incident summary for related incidents!",
              incidentUrn));
    }
  }

  /** Handle an incident update by adding to either resolved or active incidents for an entity. */
  private void handleIncidentUpdated(
      @Nonnull OperationContext operationContext,
      @Nonnull final MetadataChangeLog event,
      @Nonnull final Urn incidentUrn) {
    // 1. Fetch incident info + status
    final IncidentInfo incidentInfo =
        incidentService.getIncidentInfo(operationContext, incidentUrn);

    final IncidentInfo previousInfo;
    if (event.getAspectName().equals(INCIDENT_INFO_ASPECT_NAME)
        && event.getPreviousAspectValue() != null) {
      previousInfo =
          GenericRecordUtils.deserializeAspect(
              event.getPreviousAspectValue().getValue(),
              event.getPreviousAspectValue().getContentType(),
              IncidentInfo.class);
    } else {
      previousInfo = null;
    }

    // 2. Retrieve associated urns.
    if (incidentInfo != null) {
      final List<Urn> incidentEntities = incidentInfo.getEntities();

      // 3. If we have removed incidents from any entities, remove them from their respective
      // summary aspects
      if (previousInfo != null) {
        final Set<Urn> removedFromEntities =
            previousInfo.getEntities().stream()
                .filter(urn -> !incidentEntities.contains(urn))
                .collect(Collectors.toSet());
        if (!removedFromEntities.isEmpty()) {
          for (Urn entityUrn : removedFromEntities) {
            removeIncidentFromSummary(operationContext, incidentUrn, entityUrn);
          }
        }
      }

      // 3. For each urn, resolve the entity incidents aspect and add to active or resolved
      // incidents.
      final boolean isRestate = ChangeType.RESTATE.equals(event.getChangeType());
      final String eventRunId = SystemMetadataUtils.runIdOf(event.getSystemMetadata());
      for (Urn entityUrn : incidentEntities) {
        addIncidentToSummary(
            operationContext, incidentUrn, entityUrn, incidentInfo, isRestate, eventRunId);
      }
    } else {
      log.warn(
          String.format(
              "Failed to find incidentInfo aspect for incident with urn %s. Skipping updating incident summary for related incidents!",
              incidentUrn));
    }
  }

  /** Removes an incident to the IncidentSummary aspect for a related entity. */
  private void removeIncidentFromSummary(
      @Nonnull OperationContext operationContext,
      @Nonnull final Urn incidentUrn,
      @Nonnull final Urn entityUrn) {
    if (!HookUtils.admitsTarget(operationContext, RETIRED_TARGETS, entityUrn)) {
      return;
    }
    // 1. Fetch the latest incident summary for the entity. With none there is nothing to remove,
    // and writing an empty one would recreate a summary a soft rollback just reverted, owned by
    // no run, which would then keep the entity on a later hard rollback.
    final IncidentService.IncidentsSummaryWithRun current =
        incidentService.getIncidentsSummaryWithRun(operationContext, entityUrn);
    if (current == null) {
      return;
    }
    final IncidentsSummary summary = current.summary();

    // 2. Remove the incident from active and resolved incidents
    IncidentsSummaryUtils.removeIncidentFromResolvedSummary(incidentUrn, summary);
    IncidentsSummaryUtils.removeIncidentFromActiveSummary(incidentUrn, summary);

    // 3. Emit the change back! A removal keeps the summary's run: a run's own soft rollback
    // removes its incidents, and must not make the summary look written by someone else.
    updateIncidentSummary(operationContext, entityUrn, summary, current.runId());
  }

  /**
   * Adds an incident to the IncidentSummary aspect for a related entity. This is used to search for
   * entity by active and resolved incidents.
   */
  private void addIncidentToSummary(
      @Nonnull OperationContext operationContext,
      @Nonnull final Urn incidentUrn,
      @Nonnull final Urn entityUrn,
      @Nonnull final IncidentInfo info,
      final boolean isRestate,
      @Nullable final String eventRunId) {
    if (!HookUtils.admitsTarget(operationContext, RETIRED_TARGETS, entityUrn)) {
      return;
    }
    // 1. Fetch the latest incident summary for the entity
    final IncidentService.IncidentsSummaryWithRun current =
        incidentService.getIncidentsSummaryWithRun(operationContext, entityUrn);
    final IncidentsSummary summary = current == null ? emptySummary() : current.summary();
    IncidentStatus status = info.getStatus();
    IncidentSummaryDetails details = buildIncidentSummaryDetails(incidentUrn, info);

    // 2. Add the incident to active or resolved incidents
    if (IncidentState.ACTIVE.equals(status.getState())) {
      // First, ensure this isn't in any summaries anymore.
      IncidentsSummaryUtils.removeIncidentFromResolvedSummary(incidentUrn, summary);

      // Then, add to active.
      IncidentsSummaryUtils.addIncidentToActiveSummary(details, summary, maxIncidentHistory);

    } else if (IncidentState.RESOLVED.equals(status.getState())) {
      // First, ensure this isn't in any summaries anymore.
      IncidentsSummaryUtils.removeIncidentFromActiveSummary(incidentUrn, summary);

      // Then, add to resolved.
      IncidentsSummaryUtils.addIncidentToResolvedSummary(details, summary, maxIncidentHistory);
    }

    // 3. Emit the change back! A RESTATE replays the incident with the system metadata it was
    // first written with, and a write with no run id would still re-own an unchanged summary, so
    // a replay keeps the summary's current run.
    final String runId =
        isRestate
            ? (current == null ? null : current.runId())
            : summaryRunId(operationContext, incidentUrn, summary, eventRunId);
    updateIncidentSummary(operationContext, entityUrn, summary, runId);
  }

  /**
   * The run to write a summary under after an incident from {@code eventRunId} changed it. The
   * summary belongs to that run only while every other incident it lists was last written by the
   * same run, and while neither list is at the history limit. A summary that also lists a user's or
   * another run's incident is written with no run, so rolling the run back keeps the entity those
   * incidents point at. A failed read also falls back to no run, which keeps the entity.
   */
  @Nullable
  private String summaryRunId(
      @Nonnull OperationContext operationContext,
      @Nonnull final Urn incidentUrn,
      @Nonnull final IncidentsSummary summary,
      @Nullable final String eventRunId) {
    if (eventRunId == null) {
      return null;
    }
    // A list at the history limit may have dropped its oldest incidents, now or on an earlier
    // write, and a dropped incident still points at the entity without being listed. Its writer
    // cannot be known, so such a summary is never owned by a run.
    if (summary.getActiveIncidentDetails().size() >= maxIncidentHistory
        || summary.getResolvedIncidentDetails().size() >= maxIncidentHistory) {
      return null;
    }
    final Set<Urn> otherIncidents =
        listedIncidents(summary).stream()
            .filter(urn -> !incidentUrn.equals(urn))
            .collect(Collectors.toSet());
    if (otherIncidents.isEmpty()) {
      return eventRunId;
    }
    try {
      final Map<Urn, String> runIds =
          incidentService.getIncidentInfoRunIds(operationContext, otherIncidents);
      return otherIncidents.stream().allMatch(urn -> eventRunId.equals(runIds.get(urn)))
          ? eventRunId
          : null;
    } catch (Exception e) {
      log.warn(
          "Failed to read the runs of the incidents listed with {}; writing the summary with no run",
          incidentUrn,
          e);
      return null;
    }
  }

  /**
   * Every incident a summary lists, including the deprecated {@code activeIncidents} and {@code
   * resolvedIncidents} arrays that older summaries still carry.
   */
  @Nonnull
  private static Set<Urn> listedIncidents(@Nonnull final IncidentsSummary summary) {
    return Stream.of(
            summary.getActiveIncidentDetails().stream().map(IncidentSummaryDetails::getUrn),
            summary.getResolvedIncidentDetails().stream().map(IncidentSummaryDetails::getUrn),
            summary.getActiveIncidents().stream(),
            summary.getResolvedIncidents().stream())
        .flatMap(urns -> urns)
        .collect(Collectors.toSet());
  }

  @Nonnull
  private static IncidentsSummary emptySummary() {
    return new IncidentsSummary()
        .setResolvedIncidentDetails(new IncidentSummaryDetailsArray())
        .setActiveIncidentDetails(new IncidentSummaryDetailsArray());
  }

  @Nonnull
  private IncidentSummaryDetails buildIncidentSummaryDetails(
      @Nonnull final Urn urn, @Nonnull final IncidentInfo info) {
    IncidentSummaryDetails incidentSummaryDetails = new IncidentSummaryDetails();
    incidentSummaryDetails.setUrn(urn);
    incidentSummaryDetails.setCreatedAt(info.getCreated().getTime());
    if (IncidentType.CUSTOM.equals(info.getType())) {
      String type =
          info.getCustomType() != null ? info.getCustomType() : IncidentType.CUSTOM.name();
      incidentSummaryDetails.setType(type);
    } else {
      incidentSummaryDetails.setType(info.getType().toString());
    }
    if (info.hasPriority()) {
      incidentSummaryDetails.setPriority(info.getPriority());
    }
    if (IncidentState.RESOLVED.equals(info.getStatus().getState())) {
      incidentSummaryDetails.setResolvedAt(info.getStatus().getLastUpdated().getTime());
    }
    return incidentSummaryDetails;
  }

  /**
   * Returns true if the event should be processed, which is only true if the change is on the
   * incident status aspect
   */
  private boolean isEligibleForProcessing(@Nonnull final MetadataChangeLog event) {
    return isIncidentSoftDeleted(event) || isIncidentUpdate(event);
  }

  /** Returns true if an incident is being soft-deleted. */
  private boolean isIncidentSoftDeleted(@Nonnull final MetadataChangeLog event) {
    return INCIDENT_ENTITY_NAME.equals(event.getEntityType())
        && SUPPORTED_UPDATE_TYPES.contains(event.getChangeType())
        && isSoftDeletionEvent(event);
  }

  private boolean isSoftDeletionEvent(@Nonnull final MetadataChangeLog event) {
    if (STATUS_ASPECT_NAME.equals(event.getAspectName()) && event.getAspect() != null) {
      final Status status =
          GenericRecordUtils.deserializeAspect(
              event.getAspect().getValue(), event.getAspect().getContentType(), Status.class);
      return status.hasRemoved() && status.isRemoved();
    }
    return false;
  }

  /** Returns true if the event represents an incident deletion event. */
  private boolean isIncidentUpdate(@Nonnull final MetadataChangeLog event) {
    return INCIDENT_ENTITY_NAME.equals(event.getEntityType())
        && SUPPORTED_UPDATE_TYPES.contains(event.getChangeType())
        && SUPPORTED_UPDATE_ASPECTS.contains(event.getAspectName());
  }

  /** Updates the incidents summary for a given entity */
  private void updateIncidentSummary(
      @Nonnull OperationContext operationContext,
      @Nonnull final Urn entityUrn,
      @Nonnull final IncidentsSummary newSummary,
      @Nullable final String runId) {
    try {
      incidentService.updateIncidentsSummary(operationContext, entityUrn, newSummary, runId);
    } catch (Exception e) {
      log.error(
          String.format(
              "Failed to updated incidents summary for entity with urn %s! Skipping updating the summary",
              entityUrn),
          e);
    }
  }
}
