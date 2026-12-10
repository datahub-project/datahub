package io.datahubproject.openapi.openlineage.controller;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizerChain;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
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
import io.datahubproject.openapi.openlineage.config.DatahubOpenlineageProperties;
import io.datahubproject.openapi.openlineage.mapping.RunEventMapper;
import io.datahubproject.openlineage.generated.controller.LineageApi;
import io.datahubproject.openlineage.model.LineageBatchResult;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineageClientUtils;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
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

  @Autowired private DatahubOpenlineageProperties _properties;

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

  /**
   * One deserialized event: the first required field it lacks, if any, and the deferred conversion.
   * Keeping the two apart lets each endpoint decide how a failure is reported — a status code on
   * the single path, an entry in the response body on the batch path.
   */
  private record PreparedEvent(
      @Nullable String missingField,
      Function<RunEventMapper.MappingConfig, Stream<MetadataChangeProposal>> conversion) {}

  @Override
  public ResponseEntity<Void> postRunEventRaw(String body) {
    // Event payloads carry table names, column names and SQL text, so they stay at DEBUG rather
    // than being written to shipped logs on every request.
    log.debug("Received lineage event: {}", body);

    JsonNode parsed = parse(body, "event");
    if (!parsed.isObject()) {
      log.warn("Rejecting OpenLineage payload that is not a JSON object");
      throw new IllegalArgumentException("Malformed OpenLineage event: expected a JSON object");
    }
    return ingest(prepare(body, parsed));
  }

  /**
   * The batch counterpart of {@link #postRunEventRaw(String)}. Each event is checked and converted
   * on its own, so one unusable event does not reject the rest of the array — the point of a batch
   * for a streaming producer — while the resulting proposals are still submitted as one batch. An
   * event rejected during proposal-stage validation is omitted before anything is published. The
   * rest is submitted for asynchronous ingestion one proposal at a time with no rollback, so a
   * failure while publishing can leave part of an event published.
   *
   * <p>Authorization is not per event: it is a property of the actor, so a batch touching anything
   * the caller may not write is refused whole, exactly as a single event would be. A caller who
   * cannot write these entity types at type level, such as one whose access is scoped by domain or
   * URN, gets a generic reason for an unconvertible event rather than the conversion detail, and a
   * 403 when no event converts.
   */
  @Override
  public ResponseEntity<LineageBatchResult> postEventBatchRaw(String body) {
    log.debug("Received lineage batch: {}", body);

    JsonNode parsed = parse(body, "batch");
    if (!parsed.isArray()) {
      throw new IllegalArgumentException("Malformed OpenLineage batch: expected a JSON array");
    }
    int received = parsed.size();
    if (received > _properties.getMaxBatchSize()) {
      throw new IllegalArgumentException(
          "OpenLineage batch of "
              + received
              + " events exceeds the configured maximum of "
              + _properties.getMaxBatchSize());
    }

    OperationContext opContext = newOperationContext("postEventBatchRaw");
    // Keyed by the event's index in the request, which is the producer's only handle on an event.
    SortedMap<Integer, List<MetadataChangeProposal>> converted = new TreeMap<>();
    SortedMap<Integer, LineageBatchResult.FailedEvent> failures = new TreeMap<>();
    List<Integer> unconvertible = new ArrayList<>();
    for (int i = 0; i < received; i++) {
      List<MetadataChangeProposal> proposals = new ArrayList<>();
      BatchEventRejection rejection = convertBatchEvent(opContext, parsed.get(i), proposals);
      if (rejection == null) {
        converted.put(i, proposals);
      } else {
        // Conversion is deterministic: the same bytes fail the same way, so a resend cannot help.
        failEvent(failures, i, rejection.reason());
        if (rejection.describesConversion()) {
          unconvertible.add(i);
        }
      }
    }

    // A reported conversion failure says how an event converts, which a caller with no write access
    // must not learn. The type-level check cannot tell such a caller from one whose access is
    // scoped by domain or URN, so it only hides the detail; the per-URN check below still decides
    // the events that converted. When none did, no per-URN check would run, so the answer is 403.
    if (!unconvertible.isEmpty() && !isTypeLevelWriter(opContext)) {
      if (converted.isEmpty()) {
        throw unauthorized(opContext);
      }
      for (Integer index : unconvertible) {
        failures.put(
            index, new LineageBatchResult.FailedEvent(index, UNPROCESSABLE_EVENT_REASON, false));
      }
    }
    if (!converted.isEmpty()) {
      authorize(
          opContext,
          converted.values().stream().flatMap(List::stream).collect(Collectors.toList()));
      AspectsBatch batch = buildPerEvent(opContext, converted, failures);
      if (batch != null) {
        // With async=true each proposal is published for the MCE consumer, so "successful" means
        // accepted for ingestion, as a 201 does on the single-event path.
        _entityService.ingestProposal(opContext, batch, true);
      }
    }
    return ResponseEntity.ok(
        LineageBatchResult.of(received, converted.size(), new ArrayList<>(failures.values())));
  }

  private static final String UNPROCESSABLE_EVENT_REASON =
      "OpenLineage event could not be processed";

  private static void failEvent(
      Map<Integer, LineageBatchResult.FailedEvent> failures, int index, String reason) {
    log.warn("Skipping event {} of OpenLineage batch: {}", index, reason);
    failures.put(index, new LineageBatchResult.FailedEvent(index, reason, false));
  }

  /**
   * Builds the batch so that an event rejected during validation is omitted whole. A proposal the
   * builder or a validator rejects fails only its own event rather than the request, and the rest
   * of that event's proposals are left out too: acknowledging an event with part of its metadata
   * silently missing would tell the producer it is stored. Events that lose a proposal are removed
   * from {@code converted} and added to {@code failures}.
   *
   * @return the batch to ingest, or null when no event survived
   */
  @Nullable
  private AspectsBatch buildPerEvent(
      OperationContext opContext,
      SortedMap<Integer, List<MetadataChangeProposal>> converted,
      SortedMap<Integer, LineageBatchResult.FailedEvent> failures) {
    AuditStamp auditStamp =
        new AuditStamp().setActor(callerUrn(opContext)).setTime(System.currentTimeMillis());
    // Each pass drops at least one event, so this ends. The batch is rebuilt rather than filtered
    // because a validator can depend on the other proposals of the batch.
    while (!converted.isEmpty()) {
      // Identity, not equality: two events can produce equal proposals, and a rejected proposal
      // has to be charged to the event it came from.
      Map<MetadataChangeProposal, Integer> eventOf = new IdentityHashMap<>();
      List<MetadataChangeProposal> proposals = new ArrayList<>();
      converted.forEach(
          (index, eventProposals) ->
              eventProposals.forEach(
                  proposal -> {
                    eventOf.put(proposal, index);
                    proposals.add(proposal);
                  }));

      // A ValidationException that cannot be attributed to a proposal still escapes here and the
      // global handler maps it to 400, 403 or 412 for the whole request.
      AspectsBatchImpl batch =
          AspectsBatchImpl.builder()
              .mcpsRecordingRejected(
                  proposals, auditStamp, opContext.getRetrieverContext(), false, false)
              .buildSkippingRejected(opContext);
      if (batch.getRejectedProposals().isEmpty()) {
        return batch;
      }

      SortedMap<Integer, String> rejectedEvents = new TreeMap<>();
      for (Pair<MetadataChangeProposal, Exception> rejected : batch.getRejectedProposals()) {
        // Authorization stays a whole-batch decision, as it is for the per-URN check above.
        if (isAuthorizationFailure(rejected.getSecond())) {
          throw unauthorized(opContext);
        }
        Integer index = eventOf.get(rejected.getFirst());
        if (index == null) {
          throw new IllegalStateException(
              "Batch builder rejected a proposal that no event of the batch produced");
        }
        rejectedEvents.putIfAbsent(index, rejected.getSecond().getMessage());
      }
      rejectedEvents.forEach(
          (index, message) -> {
            converted.remove(index);
            failEvent(
                failures,
                index,
                "OpenLineage event produced an aspect that failed validation: " + message);
          });
    }
    return null;
  }

  private static boolean isAuthorizationFailure(Exception e) {
    return e instanceof ValidationException validation
        && validation.getValidationExceptionCollection() != null
        && validation
            .getValidationExceptionCollection()
            .getSubTypes()
            .contains(ValidationSubType.AUTHORIZATION);
  }

  /**
   * Why one batch event cannot be stored.
   *
   * @param describesConversion true for the failures the single-event path reports as 422 (a
   *     missing required field, a conversion error, no metadata), which are only shown to callers
   *     who could write; false for a malformed event, which is a 400 there whoever asks
   */
  private record BatchEventRejection(String reason, boolean describesConversion) {}

  /**
   * Converts one batch element, appending its proposals to {@code proposals}. Only an
   * IllegalArgumentException from the converter is the event's fault; anything else, such as an
   * NPE, is a server fault and fails the whole request with a 500 so the producer retries.
   *
   * @return why the event cannot be stored, or null when it converted
   */
  @Nullable
  private BatchEventRejection convertBatchEvent(
      OperationContext opContext, JsonNode event, List<MetadataChangeProposal> proposals) {
    if (!event.isObject()) {
      return new BatchEventRejection("Malformed OpenLineage event: expected a JSON object", false);
    }
    PreparedEvent prepared;
    try {
      prepared = prepare(event.toString(), event);
    } catch (IllegalArgumentException e) {
      return new BatchEventRejection(e.getMessage(), false);
    }
    if (prepared.missingField() != null) {
      return new BatchEventRejection(
          "OpenLineage event is missing required field " + prepared.missingField(), true);
    }
    List<MetadataChangeProposal> converted;
    try {
      converted = prepared.conversion().apply(configFor(opContext)).collect(Collectors.toList());
    } catch (IllegalArgumentException e) {
      return new BatchEventRejection(
          "OpenLineage event could not be converted: " + e.getMessage(), true);
    }
    if (converted.isEmpty()) {
      return new BatchEventRejection("OpenLineage event produced no metadata", true);
    }
    proposals.addAll(converted);
    return null;
  }

  private static JsonNode parse(String body, String what) {
    JsonNode parsed;
    try {
      parsed = OBJECT_MAPPER.readTree(body);
    } catch (Exception e) {
      log.warn("Rejecting malformed OpenLineage {} payload: {}", what, e.getMessage());
      throw new IllegalArgumentException("Malformed OpenLineage " + what + ": " + e.getMessage());
    }
    // An empty or whitespace-only body parses to null rather than throwing.
    if (parsed == null || parsed.isNull()) {
      log.warn("Rejecting empty OpenLineage {} payload", what);
      throw new IllegalArgumentException("Malformed OpenLineage " + what + ": body is empty");
    }
    return parsed;
  }

  /**
   * Classifies and deserializes one event. Deserialization is the only step whose failure means
   * "the caller sent us nonsense". It is scoped tightly on purpose: wrapping the ingest call too
   * would report a GMS write failure, including a transaction conflict, as a 400.
   */
  private PreparedEvent prepare(String body, JsonNode parsed) {
    EventKind kind = classify(parsed);
    switch (kind) {
      case DATASET:
        OpenLineage.DatasetEvent datasetEvent =
            deserialize(body, kind, new TypeReference<OpenLineage.DatasetEvent>() {});
        return new PreparedEvent(
            firstMissingRequiredField(datasetEvent),
            config -> new RunEventMapper().map(datasetEvent, config));
      case JOB:
        OpenLineage.JobEvent jobEvent =
            deserialize(body, kind, new TypeReference<OpenLineage.JobEvent>() {});
        return new PreparedEvent(
            firstMissingRequiredField(jobEvent.getJob()),
            config -> new RunEventMapper().map(jobEvent, config));
      case RUN:
      default:
        OpenLineage.RunEvent runEvent;
        try {
          runEvent = OpenLineageClientUtils.runEventFromJson(body);
        } catch (Exception e) {
          log.warn("Rejecting malformed OpenLineage {} payload: {}", kind, e.getMessage());
          throw new IllegalArgumentException("Malformed OpenLineage event: " + e.getMessage());
        }
        return prepare(runEvent);
    }
  }

  private PreparedEvent prepare(OpenLineage.RunEvent runEvent) {
    return new PreparedEvent(
        firstMissingRequiredField(runEvent),
        config -> new RunEventMapper().map(runEvent, config));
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
    return ingest(prepare(openlineageRunEvent));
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
   * Single-event tail for all three event kinds: check required fields, convert, authorize, then
   * ingest as one batch. A caller fault is a 422; a genuine server failure still surfaces as a 500
   * so the producer retries rather than dropping the event.
   */
  private ResponseEntity<Void> ingest(PreparedEvent event) {
    OperationContext opContext = newOperationContext("postRunEventRaw");

    // The converter dereferences these without checks, so a missing one would otherwise surface as
    // an NPE and be reported as a server fault the producer keeps retrying.
    if (event.missingField() != null) {
      throw rejectUnconvertible(
          opContext, "OpenLineage event is missing required field " + event.missingField(), null);
    }

    // The converter signals a caller fault with IllegalArgumentException; anything else (an NPE,
    // an aspect serialization failure) is a server fault and is left to surface as a 500.
    List<MetadataChangeProposal> proposals;
    try {
      proposals = event.conversion().apply(configFor(opContext)).collect(Collectors.toList());
    } catch (IllegalArgumentException e) {
      throw rejectUnconvertible(
          opContext, "OpenLineage event could not be converted: " + e.getMessage(), e);
    }
    // Acknowledging an event that wrote nothing would tell the producer its metadata is stored.
    if (proposals.isEmpty()) {
      throw rejectUnconvertible(opContext, "OpenLineage event produced no metadata", null);
    }

    write(opContext, proposals);
    return new ResponseEntity<>(HttpStatus.CREATED);
  }

  /**
   * The config to convert one event with. The registry is read as the system, so a claim reaches
   * the event only if the sender may read its connection.
   */
  private RunEventMapper.MappingConfig configFor(OperationContext opContext) {
    return _mappingConfig.forSender(
        urn ->
            EntityAuthorizationUtils.isAPIAuthorizedEntityUrns(
                opContext, ApiOperation.READ, List.of(urn)));
  }

  private OperationContext newOperationContext(String operationName) {
    Authentication authentication = AuthenticationContext.getAuthentication();
    return OperationContext.asSession(
        systemOperationContext,
        RequestContext.builder()
            .buildOpenapi(authentication.getActor().toUrnStr(), request, operationName, List.of())
            .withUsageOperation(UsageOperation.METADATA_INGEST),
        _authorizerChain,
        authentication,
        true);
  }

  /** Single-event write: authorizes, then ingests the event's proposals as one batch. */
  private void write(OperationContext opContext, List<MetadataChangeProposal> proposals) {
    authorize(opContext, proposals);

    AuditStamp auditStamp =
        new AuditStamp().setActor(callerUrn(opContext)).setTime(System.currentTimeMillis());

    // Plain mcps() drops a proposal it cannot turn into a batch item and only logs it. Record
    // those instead and refuse the write rather than acknowledge it with part of its metadata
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

    // One ingestProposal call. With async=true each proposal is published for the MCE consumer on
    // its own, with no rollback: 201 means accepted for ingestion, not committed, and a failure
    // partway can leave some proposals published.
    _entityService.ingestProposal(opContext, batch, true);
  }

  /**
   * Authorization has to happen here rather than being left to the entity service: this endpoint
   * writes through EntityServiceImpl, which is the storage layer and performs no privilege check.
   */
  private static void authorize(
      OperationContext opContext, List<MetadataChangeProposal> proposals) {
    List<Pair<MetadataChangeProposal, Integer>> denied =
        EntityAuthorizationUtils.isAPIAuthorizedIngest(
                opContext, opContext.getEntityRegistry(), proposals)
            .stream()
            .filter(p -> p.getSecond() != com.linkedin.restli.common.HttpStatus.S_200_OK.getCode())
            .collect(Collectors.toList());
    if (!denied.isEmpty()) {
      throw new UnauthorizedException(
          callerUrn(opContext)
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
  }

  /**
   * The session actor, not getActorContext(): these contexts allow system authentication, so
   * getActorContext() would name the system actor, in a message and in the audit stamp alike.
   */
  private static Urn callerUrn(OperationContext opContext) {
    return opContext.getSessionActorContext().getActorUrn();
  }

  /**
   * Conversion runs before the per-URN authorization check because the URNs come out of it. So that
   * a caller with no write access learns nothing about how an event converts, the detailed 422 is
   * only returned to callers who could write the entity types this endpoint produces; the rest get
   * 403. This type-level check cannot match URN- or domain-scoped policies, which is why it is used
   * only on this failure path and never to gate a write.
   */
  private RuntimeException rejectUnconvertible(
      OperationContext opContext, String message, @Nullable Exception cause) {
    if (!isTypeLevelWriter(opContext)) {
      return unauthorized(opContext);
    }
    log.warn(message, cause);
    return new UnprocessableEntityException(message);
  }

  private static boolean isTypeLevelWriter(OperationContext opContext) {
    return EntityAuthorizationUtils.isAPIAuthorizedWriteEntityTypes(
        opContext, ApiOperation.UPDATE, WRITTEN_ENTITY_TYPES);
  }

  private static UnauthorizedException unauthorized(OperationContext opContext) {
    return new UnauthorizedException(
        callerUrn(opContext) + " is unauthorized to ingest OpenLineage lineage");
  }
}
