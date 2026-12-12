package io.datahubproject.openapi.openlineage.controller;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.usage.UsageOperation;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.datahubproject.openapi.exception.UnprocessableEntityException;
import io.datahubproject.openapi.openlineage.mapping.RunEventMapper;
import io.datahubproject.openlineage.generated.controller.LineageApi;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineageClientUtils;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/openapi/openlineage/api/v1")
@Slf4j
public class LineageApiImpl implements LineageApi {
  private static final ObjectMapper OBJECT_MAPPER = OpenLineageClientUtils.newObjectMapper();

  /** Every entity type the OpenLineage converter can emit. */
  private static final List<String> WRITTEN_ENTITY_TYPES =
      List.of(
          Constants.DATA_FLOW_ENTITY_NAME,
          Constants.DATA_JOB_ENTITY_NAME,
          Constants.DATASET_ENTITY_NAME,
          Constants.DATA_PROCESS_INSTANCE_ENTITY_NAME);

  @Autowired private RunEventMapper.MappingConfig _mappingConfig;

  @Autowired private EntityServiceImpl _entityService;

  @Autowired private AuthorizerChain _authorizerChain;

  @Autowired
  @Qualifier("systemOperationContext")
  OperationContext systemOperationContext;

  @Override
  public Optional<ObjectMapper> getObjectMapper() {
    return Optional.of(OBJECT_MAPPER);
  }

  @Autowired private HttpServletRequest request;

  @Override
  public ResponseEntity<Void> postRunEventRaw(String body) {
    // Event payloads carry table names, column names and SQL text, so they stay at DEBUG rather
    // than being written to shipped logs on every request.
    log.debug("Received lineage event: {}", body);
    OpenLineage.RunEvent openlineageRunEvent;
    try {
      openlineageRunEvent = OpenLineageClientUtils.runEventFromJson(body);
    } catch (Exception e) {
      log.warn("Rejecting malformed OpenLineage payload: {}", e.getMessage());
      throw new IllegalArgumentException("Malformed OpenLineage event: " + e.getMessage());
    }
    log.debug("Deserialized to lineage event: {}", openlineageRunEvent);
    return postRunEventRaw(openlineageRunEvent);
  }

  public ResponseEntity<Void> postRunEventRaw(OpenLineage.RunEvent openlineageRunEvent) {
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(
                    authentication.getActor().toUrnStr(), request, "postRunEventRaw", List.of())
                .withUsageOperation(UsageOperation.METADATA_INGEST),
            _authorizerChain,
            authentication,
            true);

    AuditStamp auditStamp =
        new AuditStamp()
            .setActor(UrnUtils.getUrn(authentication.getActor().toUrnStr()))
            .setTime(System.currentTimeMillis());

    // The converter dereferences these without checks, so a missing one would otherwise surface as
    // an NPE and be reported as a server fault the producer keeps retrying.
    String missingField = firstMissingRequiredField(openlineageRunEvent);
    if (missingField != null) {
      throw rejectUnconvertible(
          opContext, "OpenLineage event is missing required field " + missingField, null);
    }

    // The converter signals a caller fault with IllegalArgumentException; anything else (an NPE,
    // an aspect serialization failure) is a server fault and is left to surface as a 500 so the
    // producer retries rather than dropping the event.
    List<MetadataChangeProposal> proposals;
    try {
      proposals =
          new RunEventMapper()
              .map(openlineageRunEvent, this._mappingConfig.forRequest())
              .collect(Collectors.toList());
    } catch (IllegalArgumentException e) {
      throw rejectUnconvertible(
          opContext, "OpenLineage event could not be converted: " + e.getMessage(), e);
    }

    // Authorization has to happen here rather than being left to the entity service: this endpoint
    // writes through EntityServiceImpl, which is the storage layer and performs no privilege check.
    List<Pair<MetadataChangeProposal, Integer>> denied =
        EntityAuthorizationUtils.isAPIAuthorizedIngest(
                opContext, opContext.getEntityRegistry(), proposals)
            .stream()
            .filter(p -> p.getSecond() != com.linkedin.restli.common.HttpStatus.S_200_OK.getCode())
            .collect(Collectors.toList());
    if (!denied.isEmpty()) {
      throw new UnauthorizedException(
          authentication.getActor().toUrnStr()
              + " is unauthorized to ingest OpenLineage lineage for: "
              + denied.stream()
                  .map(
                      p ->
                          p.getFirst().getEntityUrn() == null
                              ? p.getFirst().getEntityType()
                              : p.getFirst().getEntityUrn().toString())
                  .distinct()
                  .collect(Collectors.joining(", ")));
    }

    // Plain mcps() drops a proposal it cannot turn into a batch item and only logs it. Record
    // those instead and refuse the event rather than acknowledge it with part of its metadata
    // silently missing. Do not compare proposals.size() with getItems().size(): getItems() also
    // leaves out exact repeats (a dataset that is both input and output), which are accepted.
    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(
                proposals, auditStamp, opContext.getRetrieverContext(), false, false)
            .build(opContext);
    List<Pair<MetadataChangeProposal, Exception>> rejected = batch.getRejectedProposals();
    for (Pair<MetadataChangeProposal, Exception> r : rejected) {
      // Keep the status plain mcps() gave a proposal that fails validation (400).
      if (r.getSecond() instanceof ValidationException validationException) {
        throw validationException;
      }
    }
    if (!rejected.isEmpty()) {
      throw new UnprocessableEntityException(
          "OpenLineage event produced "
              + rejected.size()
              + " of "
              + proposals.size()
              + " aspects that failed validation; nothing was ingested");
    }

    // Submitted as one batch rather than proposal by proposal. With async=true the batch is queued
    // for the MCE consumer, so 201 means accepted for ingestion, not committed.
    _entityService.ingestProposal(opContext, batch, true);
    return new ResponseEntity<>(HttpStatus.CREATED);
  }

  @Nullable
  private static String firstMissingRequiredField(OpenLineage.RunEvent event) {
    if (event.getRun() == null || event.getRun().getRunId() == null) {
      return "run.runId";
    }
    if (event.getJob() == null) {
      return "job";
    }
    if (event.getJob().getNamespace() == null) {
      return "job.namespace";
    }
    if (event.getJob().getName() == null) {
      return "job.name";
    }
    return null;
  }

  /**
   * Conversion runs before the per-URN authorization check because the URNs come out of it. So that
   * a caller with no write access learns nothing about how an event converts, the detailed 422 is
   * only returned to callers who could write the entity types this endpoint produces; the rest get
   * 403. This type-level check cannot match URN- or domain-scoped policies, which is why it is used
   * only on this failure path and never to gate a write.
   */
  // The session actor, not getActorContext(): this context allows system authentication, so
  // getActorContext() would name the system actor in the message.
  private RuntimeException rejectUnconvertible(
      OperationContext opContext, String message, @Nullable Exception cause) {
    if (!EntityAuthorizationUtils.isAPIAuthorizedWriteEntityTypes(
        opContext, ApiOperation.UPDATE, WRITTEN_ENTITY_TYPES)) {
      return new UnauthorizedException(
          opContext.getSessionActorContext().getActorUrn().toString()
              + " is unauthorized to ingest OpenLineage lineage");
    }
    log.warn(message, cause);
    return new UnprocessableEntityException(message);
  }
}
