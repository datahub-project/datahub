package io.datahubproject.openapi.openlineage.controller;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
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
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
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

  /**
   * OpenLineage 2.0 defines three top-level events. {@code RunEvent} reports an execution; {@code
   * JobEvent} and {@code DatasetEvent} carry metadata with no run attached, which is how producers
   * describe a job or a table they did not just execute or write.
   */
  private enum EventKind {
    RUN,
    JOB,
    DATASET
  }

  @Override
  public ResponseEntity<Void> postRunEventRaw(String body) {
    // Event payloads carry table names, column names and SQL text, so they stay at DEBUG rather
    // than being written to shipped logs on every request.
    log.debug("Received lineage event: {}", body);

    JsonNode parsed;
    try {
      parsed = OBJECT_MAPPER.readTree(body);
    } catch (Exception e) {
      log.warn("Rejecting malformed OpenLineage payload: {}", e.getMessage());
      throw new IllegalArgumentException("Malformed OpenLineage event: " + e.getMessage());
    }
    // An empty or whitespace-only body parses to null rather than throwing.
    if (parsed == null || parsed.isNull() || !parsed.isObject()) {
      log.warn("Rejecting OpenLineage payload that is not a JSON object");
      throw new IllegalArgumentException("Malformed OpenLineage event: expected a JSON object");
    }

    EventKind kind = classify(parsed);
    // Deserialization is the only step whose failure means "the caller sent us nonsense". It is
    // scoped tightly on purpose: wrapping the ingest call too would report a GMS write failure,
    // including a transaction conflict, as a 400.
    switch (kind) {
      case DATASET:
        OpenLineage.DatasetEvent datasetEvent =
            deserialize(body, kind, new TypeReference<OpenLineage.DatasetEvent>() {});
        return ingest(
            firstMissingRequiredField(datasetEvent),
            mapper -> mapper.map(datasetEvent, this._mappingConfig.forRequest()));
      case JOB:
        OpenLineage.JobEvent jobEvent =
            deserialize(body, kind, new TypeReference<OpenLineage.JobEvent>() {});
        return ingest(
            firstMissingRequiredField(jobEvent.getJob()),
            mapper -> mapper.map(jobEvent, this._mappingConfig.forRequest()));
      case RUN:
      default:
        OpenLineage.RunEvent runEvent;
        try {
          runEvent = OpenLineageClientUtils.runEventFromJson(body);
        } catch (Exception e) {
          log.warn("Rejecting malformed OpenLineage {} payload: {}", kind, e.getMessage());
          throw new IllegalArgumentException("Malformed OpenLineage event: " + e.getMessage());
        }
        return postRunEventRaw(runEvent);
    }
  }

  private static <T> T deserialize(String body, EventKind kind, TypeReference<T> type) {
    try {
      return OpenLineageClientUtils.fromJson(body, type);
    } catch (Exception e) {
      log.warn("Rejecting malformed OpenLineage {} payload: {}", kind, e.getMessage());
      throw new IllegalArgumentException("Malformed OpenLineage event: " + e.getMessage());
    }
  }

  /**
   * The {@code schemaURL} is the spec's own discriminator, so it decides when present. Producers do
   * omit it, though, so fall back to the event's shape: only a RunEvent has a {@code run}, and only
   * a DatasetEvent has a top-level {@code dataset}.
   */
  private static EventKind classify(JsonNode event) {
    JsonNode schemaUrl = event.get("schemaURL");
    if (schemaUrl != null && schemaUrl.isTextual()) {
      String url = schemaUrl.asText();
      if (url.endsWith("DatasetEvent")) {
        return EventKind.DATASET;
      }
      if (url.endsWith("JobEvent")) {
        return EventKind.JOB;
      }
      if (url.endsWith("RunEvent")) {
        return EventKind.RUN;
      }
    }
    // isObject rather than has: a JSON null is still "present", and clients that serialize
    // optional fields emit "run": null on a JobEvent. Treating that as a RunEvent reproduces
    // exactly the null-run failure this dispatch exists to prevent.
    if (event.path("run").isObject()) {
      return EventKind.RUN;
    }
    if (event.path("dataset").isObject()) {
      return EventKind.DATASET;
    }
    if (event.path("job").isObject()) {
      return EventKind.JOB;
    }
    // Unrecognised shape: let the RunEvent path produce the error, as it did before dispatch.
    return EventKind.RUN;
  }

  public ResponseEntity<Void> postRunEventRaw(OpenLineage.RunEvent openlineageRunEvent) {
    return ingest(
        firstMissingRequiredField(openlineageRunEvent),
        mapper -> mapper.map(openlineageRunEvent, this._mappingConfig.forRequest()));
  }

  @Nullable
  private static String firstMissingRequiredField(OpenLineage.RunEvent event) {
    if (event.getRun() == null || event.getRun().getRunId() == null) {
      return "run.runId";
    }
    return firstMissingRequiredField(event.getJob());
  }

  @Nullable
  private static String firstMissingRequiredField(@Nullable OpenLineage.Job job) {
    if (job == null) {
      return "job";
    }
    if (job.getNamespace() == null) {
      return "job.namespace";
    }
    if (job.getName() == null) {
      return "job.name";
    }
    return null;
  }

  @Nullable
  private static String firstMissingRequiredField(OpenLineage.DatasetEvent event) {
    if (event.getDataset() == null) {
      return "dataset";
    }
    if (event.getDataset().getNamespace() == null) {
      return "dataset.namespace";
    }
    if (event.getDataset().getName() == null) {
      return "dataset.name";
    }
    return null;
  }

  /**
   * Shared tail for all three event kinds: check required fields, convert, authorize, then ingest
   * as one batch. A caller fault is a 422; a genuine server failure still surfaces as a 500 so the
   * producer retries rather than dropping the event.
   */
  private ResponseEntity<Void> ingest(
      @Nullable String missingField,
      Function<RunEventMapper, Stream<MetadataChangeProposal>> conversion) {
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
    if (missingField != null) {
      throw rejectUnconvertible(
          opContext, "OpenLineage event is missing required field " + missingField, null);
    }

    // The converter signals a caller fault with IllegalArgumentException; anything else (an NPE,
    // an aspect serialization failure) is a server fault and is left to surface as a 500.
    List<MetadataChangeProposal> proposals;
    try {
      proposals = conversion.apply(new RunEventMapper()).collect(Collectors.toList());
    } catch (IllegalArgumentException e) {
      throw rejectUnconvertible(
          opContext, "OpenLineage event could not be converted: " + e.getMessage(), e);
    }
    // Acknowledging an event that wrote nothing would tell the producer its metadata is stored.
    if (proposals.isEmpty()) {
      throw rejectUnconvertible(opContext, "OpenLineage event produced no metadata", null);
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
