package com.linkedin.metadata.entity.ebean.batch;

import static com.linkedin.metadata.Constants.IF_ENTITY_EXISTS_HEADER_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.batch.PatchMCP;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.aspect.patch.template.TemplateUtil;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.JacksonStreamConstraints;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import jakarta.json.JsonObject;
import jakarta.json.JsonPatch;
import jakarta.json.JsonString;
import jakarta.json.JsonValue;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Getter
@Builder(toBuilder = true)
public class PatchItemImpl implements PatchMCP {
  private static final ObjectMapper OBJECT_MAPPER = JacksonStreamConstraints.createObjectMapper();

  // A JSON property name (patch key) longer than this previously failed with a Jackson
  // StreamConstraintsException (default maxNameLength=50000). Such names are now accepted, but we
  // log which entity/aspect/key was oversized — the exception never included the offending name, so
  // these were impossible to identify from logs. Configurable; defaults to the old limit.
  private static final int OVERSIZED_NAME_WARN_THRESHOLD =
      Integer.parseInt(
          System.getenv().getOrDefault("INGESTION_OVERSIZED_NAME_WARN_THRESHOLD", "50000"));

  // A JSON string value longer than this is flagged as approaching the maxStringLength
  // deserialization limit (MAX_JACKSON_STRING_SIZE, 16MB) — e.g. an enormous SQL statement or view
  // definition. Unlike names this limit is not being raised; the warning just identifies which
  // field is at risk before it fails. Configurable; default 10M chars to keep noise low.
  private static final int OVERSIZED_VALUE_WARN_THRESHOLD =
      Integer.parseInt(
          System.getenv().getOrDefault("INGESTION_OVERSIZED_VALUE_WARN_THRESHOLD", "10000000"));

  // urn an urn associated with the new aspect
  private final Urn urn;
  // aspectName name of the aspect being inserted
  private final String aspectName;
  private SystemMetadata systemMetadata;
  private final AuditStamp auditStamp;

  @Nonnull private final JsonPatch patch;
  @Nullable private final GenericJsonPatch genericJsonPatch;

  private final MetadataChangeProposal metadataChangeProposal;

  // derived
  private final EntitySpec entitySpec;
  private final AspectSpec aspectSpec;

  @Nonnull
  @Override
  public ChangeType getChangeType() {
    return ChangeType.PATCH;
  }

  @Nullable
  @Override
  public RecordTemplate getRecordTemplate() {
    return null;
  }

  @Nonnull
  public MetadataChangeProposal getMetadataChangeProposal() {
    if (metadataChangeProposal != null) {
      return metadataChangeProposal;
    } else {
      final MetadataChangeProposal mcp = new MetadataChangeProposal();
      mcp.setEntityUrn(getUrn());
      mcp.setChangeType(getChangeType());
      mcp.setEntityType(getEntitySpec().getName());
      mcp.setAspectName(getAspectName());
      mcp.setAspect(
          genericJsonPatch != null
              ? GenericRecordUtils.serializePatch(genericJsonPatch, OBJECT_MAPPER)
              : GenericRecordUtils.serializePatch(getPatch()));
      mcp.setSystemMetadata(getSystemMetadata());
      mcp.setEntityKeyAspect(
          GenericRecordUtils.serializeAspect(
              EntityKeyUtils.convertUrnToEntityKey(getUrn(), entitySpec.getKeyAspectSpec())));
      return mcp;
    }
  }

  @Override
  public void setSystemMetadata(@Nonnull SystemMetadata systemMetadata) {
    this.systemMetadata = systemMetadata;
    if (this.metadataChangeProposal != null) {
      this.metadataChangeProposal.setSystemMetadata(systemMetadata);
    }
  }

  /**
   * The aspect {@code item} would write, for validators that run before the transaction. A PATCH
   * arrives as a {@link PatchItemImpl} by default, or as a {@code ProposedItem} under alternate MCP
   * validation; neither carries the resulting aspect, so the patch is applied to {@code current}
   * here. {@code current} may be null: a generic JSON patch can create the aspect from scratch.
   * Throws if the patch cannot be applied; callers choose whether that fails closed.
   */
  @Nullable
  public static <T extends RecordTemplate> T resolveProposedAspect(
      @Nonnull BatchItem item,
      @Nullable T current,
      @Nonnull AspectRetriever aspectRetriever,
      @Nonnull Class<T> clazz) {
    if (!ChangeType.PATCH.equals(item.getChangeType()) || !(item instanceof MCPItem)) {
      return item.getAspect(clazz);
    }
    PatchItemImpl patchItem =
        item instanceof PatchItemImpl
            ? (PatchItemImpl) item
            : PatchItemImpl.builder()
                .build(
                    ((MCPItem) item).getMetadataChangeProposal(),
                    item.getAuditStamp(),
                    aspectRetriever.getEntityRegistry());
    return patchItem.applyPatch(current, aspectRetriever).getAspect(clazz);
  }

  /**
   * Stored values of {@code aspectName} for the PATCH items in {@code items}, read in one batched
   * lookup, as the base for {@link #resolveProposedAspect}. Non-PATCH items carry their own aspect,
   * so writes without a PATCH cost no read.
   */
  @Nonnull
  public static <T extends RecordTemplate> Map<Urn, T> readStoredForPatches(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull AspectRetriever aspectRetriever,
      @Nonnull Collection<? extends BatchItem> items,
      @Nonnull String aspectName,
      @Nonnull Class<T> clazz) {
    Set<Urn> patchUrns =
        items.stream()
            .filter(item -> ChangeType.PATCH.equals(item.getChangeType()))
            .map(BatchItem::getUrn)
            .collect(Collectors.toSet());
    Map<Urn, T> stored = new HashMap<>();
    AspectRetriever.getLatestAspectObjectsAcrossEntityTypes(
            aspectRetriever, operationContext, patchUrns, Set.of(aspectName))
        .forEach(
            (urn, aspects) -> {
              Aspect aspect = aspects.get(aspectName);
              if (aspect != null) {
                stored.put(urn, RecordUtils.toRecordTemplate(clazz, aspect.data()));
              }
            });
    return stored;
  }

  /**
   * Returns {@code item} rebuilt with {@code If-Entity-Exists: true}, so the write is dropped when
   * the entity no longer exists instead of re-creating it with a new key aspect. Meant for cleanup
   * patches that are applied asynchronously and can reach an entity deleted in the meantime.
   *
   * <p>Other headers are kept. The rebuilt item shares the system metadata instance of {@code
   * item}, so changes made to it afterwards reach the proposal that is written.
   */
  @Nonnull
  public static PatchItemImpl withIfEntityExists(
      @Nonnull PatchItemImpl item, @Nonnull EntityRegistry entityRegistry) {
    MetadataChangeProposal mcp = item.getMetadataChangeProposal();
    // Header lookups ignore case and take any match, so a differently-cased copy must not survive.
    Map<String, String> headers = new HashMap<>();
    if (mcp.getHeaders() != null) {
      mcp.getHeaders().entrySet().stream()
          .filter(entry -> !IF_ENTITY_EXISTS_HEADER_NAME.equalsIgnoreCase(entry.getKey()))
          .forEach(entry -> headers.put(entry.getKey(), entry.getValue()));
    }
    headers.put(IF_ENTITY_EXISTS_HEADER_NAME, Boolean.toString(true));
    mcp.setHeaders(new StringMap(headers));
    return PatchItemImpl.builder().build(mcp, item.getAuditStamp(), entityRegistry);
  }

  public ChangeItemImpl applyPatch(RecordTemplate recordTemplate, AspectRetriever aspectRetriever) {
    warnOnOversizedPatchContent();
    if (!aspectRetriever.getEntityRegistry().getAspectTemplateEngine().hasTemplate(aspectName)) {
      // No template to interpret the paths: apply the RFC 6902 ops generically, but only to
      // fields the aspect has. Validation trims unknown fields, so a patch to any other path
      // would otherwise succeed while dropping its change.
      List<String> unknownPaths =
          TemplateUtil.unknownPaths(
              getPatch(),
              aspectSpec.getPegasusSchema(),
              genericJsonPatch != null ? genericJsonPatch.getArrayPrimaryKeys() : Map.of());
      if (!unknownPaths.isEmpty()) {
        throw new ValidationException(
            String.format(
                "Patch paths %s do not exist in aspect %s of %s",
                unknownPaths, getAspectName(), getUrn()));
      }
      return applyGenericPatch(recordTemplate, aspectRetriever);
    }
    if (genericJsonPatch != null
        && (!genericJsonPatch.getArrayPrimaryKeys().isEmpty()
            || genericJsonPatch.isForceGenericPatch())) {
      return applyGenericPatch(recordTemplate, aspectRetriever);
    }
    return applyTemplatePatch(recordTemplate, aspectRetriever);
  }

  /** A piece of patch content that exceeds a configured Jackson read constraint. */
  record OversizedContent(Kind kind, String path, String sample, int length) {
    enum Kind {
      NAME,
      VALUE
    }
  }

  /**
   * Logs which entity/aspect carried an over-long JSON property name (maxNameLength) or string
   * value (maxStringLength) in this patch.
   *
   * <p>Jackson's {@code StreamConstraintsException} never includes the offending name/value, so
   * oversized field paths (e.g. deeply-nested dbt struct column-level lineage) or huge values (e.g.
   * a very large SQL statement) were impossible to identify from logs. Purely diagnostic — never
   * affects ingestion.
   */
  private void warnOnOversizedPatchContent() {
    try {
      for (OversizedContent c :
          findOversizedContent(
              getPatch(), OVERSIZED_NAME_WARN_THRESHOLD, OVERSIZED_VALUE_WARN_THRESHOLD)) {
        if (c.kind() == OversizedContent.Kind.NAME) {
          log.warn(
              "Oversized JSON key in patch: urn={}, aspect={}, keyLength={} (warn threshold {}). "
                  + "Key prefix: '{}…'. The write will succeed (maxNameLength raised), but a key this "
                  + "large is likely unusable downstream (UI / Elasticsearch); review the source "
                  + "(e.g. a deeply-nested dbt struct field path).",
              getUrn(),
              getAspectName(),
              c.length(),
              OVERSIZED_NAME_WARN_THRESHOLD,
              c.sample().substring(0, Math.min(c.sample().length(), 200)));
        } else {
          log.warn(
              "Oversized JSON string value in patch: urn={}, aspect={}, path={}, valueLength={} "
                  + "(warn threshold {}). A value this large approaches the maxStringLength "
                  + "deserialization limit and is likely unusable downstream; review the source "
                  + "(e.g. a very large SQL statement or view definition).",
              getUrn(),
              getAspectName(),
              c.path(),
              c.length(),
              OVERSIZED_VALUE_WARN_THRESHOLD);
        }
      }
    } catch (Exception e) {
      // Diagnostic only — must never affect ingestion.
      log.debug("Could not scan patch for oversized content: {}", e.getMessage());
    }
  }

  /**
   * Finds patch content that exceeds the given limits: property names (JSON-Pointer path segments)
   * longer than {@code nameThreshold}, and string values longer than {@code valueThreshold}.
   * Package-private and pure (no logging / instance state) so it can be unit tested directly.
   */
  static List<OversizedContent> findOversizedContent(
      JsonPatch patch, int nameThreshold, int valueThreshold) {
    List<OversizedContent> findings = new ArrayList<>();
    for (JsonValue op : patch.toJsonArray()) {
      JsonObject opObj = op.asJsonObject();
      String path = opObj.getString("path", "");

      // (1) over-long property NAME — each '/'-separated path segment is a name. Walk segment
      // boundaries with indexOf rather than split("/") so the common case (no oversized key)
      // allocates nothing — a substring is only materialized on an actual hit.
      int start = 0;
      while (start <= path.length()) {
        int slash = path.indexOf('/', start);
        int end = (slash < 0) ? path.length() : slash;
        if (end - start > nameThreshold) {
          String key = path.substring(start, end).replace("~1", "/").replace("~0", "~");
          findings.add(new OversizedContent(OversizedContent.Kind.NAME, path, key, key.length()));
        }
        if (slash < 0) {
          break;
        }
        start = slash + 1;
      }

      // (2) over-long string VALUE — recurse into the op's value.
      JsonValue value = opObj.get("value");
      if (value != null) {
        collectOversizedStringValues(path, value, valueThreshold, findings);
      }
    }
    return findings;
  }

  /**
   * Recursively collects JSON string values longer than {@code threshold}. The length check is O(1)
   * per node, so this stays cheap even for large patches.
   */
  private static void collectOversizedStringValues(
      String path, JsonValue value, int threshold, List<OversizedContent> findings) {
    switch (value.getValueType()) {
      case STRING:
        int length = ((JsonString) value).getString().length();
        if (length > threshold) {
          findings.add(new OversizedContent(OversizedContent.Kind.VALUE, path, null, length));
        }
        break;
      case OBJECT:
        for (JsonValue child : value.asJsonObject().values()) {
          collectOversizedStringValues(path, child, threshold, findings);
        }
        break;
      case ARRAY:
        for (JsonValue child : value.asJsonArray()) {
          collectOversizedStringValues(path, child, threshold, findings);
        }
        break;
      default:
        // NUMBER / TRUE / FALSE / NULL — nothing to check.
    }
  }

  private ChangeItemImpl applyGenericPatch(
      RecordTemplate recordTemplate, AspectRetriever aspectRetriever) {
    // Prefer the registered template's default (e.g. GlossaryTermsTemplate.getDefault() which
    // injects the required auditStamp) over a bare constructor call which yields an incomplete
    // object that fails validation.
    AspectTemplateEngine templateEngine =
        aspectRetriever.getEntityRegistry().getAspectTemplateEngine();
    RecordTemplate templateDefault = templateEngine.getDefaultTemplate(getAspectName());
    if (templateDefault == null) {
      try {
        templateDefault = aspectSpec.getDataTemplateClass().getDeclaredConstructor().newInstance();
      } catch (ReflectiveOperationException e) {
        throw new RuntimeException(e);
      }
    }
    GenericPatchTemplate<? extends RecordTemplate> genericPatchTemplate =
        GenericPatchTemplate.builder()
            // Null when the ops cannot be modelled as a GenericJsonPatch (move/copy); there are
            // then no array keys and the raw patch is applied.
            .genericJsonPatch(
                genericJsonPatch != null
                    ? genericJsonPatch
                    : GenericJsonPatch.builder().patch(List.of()).build())
            .templateType(aspectSpec.getDataTemplateClass())
            .templateDefault(templateDefault)
            .build();
    return ChangeItemImpl.fromPatch(
        urn,
        aspectSpec,
        recordTemplate,
        genericPatchTemplate,
        getPatch(),
        getMetadataChangeProposal(),
        getSystemMetadata(),
        auditStamp,
        aspectRetriever);
  }

  private ChangeItemImpl applyTemplatePatch(
      RecordTemplate recordTemplate, AspectRetriever aspectRetriever) {
    ChangeItemImpl.ChangeItemImplBuilder builder =
        ChangeItemImpl.builder()
            .urn(getUrn())
            .aspectName(getAspectName())
            .metadataChangeProposal(getMetadataChangeProposal())
            .auditStamp(auditStamp)
            .systemMetadata(getSystemMetadata());

    AspectTemplateEngine aspectTemplateEngine =
        aspectRetriever.getEntityRegistry().getAspectTemplateEngine();

    RecordTemplate currentValue =
        recordTemplate != null
            ? recordTemplate
            : aspectTemplateEngine.getDefaultTemplate(getAspectName());

    if (currentValue == null) {
      // Attempting to patch a value to an aspect which has no default value and no existing value.
      throw new UnsupportedOperationException(
          String.format(
              "Patch not supported for aspect with name %s. "
                  + "Default aspect is required because no aspect currently exists for urn %s.",
              getAspectName(), getUrn()));
    }

    try {
      builder.recordTemplate(
          aspectTemplateEngine.applyPatch(currentValue, getPatch(), getAspectSpec()));
    } catch (JsonProcessingException e) {
      throw new RuntimeException(e);
    }

    return builder.build(aspectRetriever);
  }

  public static class PatchItemImplBuilder {

    // Ensure use of other builders
    private PatchItemImpl build() {
      return null;
    }

    public PatchItemImpl.PatchItemImplBuilder systemMetadata(SystemMetadata systemMetadata) {
      this.systemMetadata = SystemMetadataUtils.generateSystemMetadataIfEmpty(systemMetadata);
      return this;
    }

    public PatchItemImpl.PatchItemImplBuilder aspectSpec(AspectSpec aspectSpec) {
      if (!MCPItem.isValidChangeType(ChangeType.PATCH, aspectSpec)) {
        throw new UnsupportedOperationException(
            "ChangeType not supported: " + ChangeType.PATCH + " for aspect " + this.aspectName);
      }
      this.aspectSpec = aspectSpec;
      return this;
    }

    public PatchItemImpl.PatchItemImplBuilder patch(JsonPatch patch) {
      if (patch == null) {
        throw new IllegalArgumentException(String.format("Missing patch to apply. Item: %s", this));
      }
      this.patch = patch;
      return this;
    }

    public PatchItemImpl.PatchItemImplBuilder patch(GenericJsonPatch genericPatch) {
      this.genericJsonPatch = genericPatch;
      return patch(genericPatch.getJsonPatch());
    }

    public PatchItemImpl build(EntityRegistry entityRegistry) {
      if (handling().toleratesUnknownEntityAspect()) {
        // Check the entity type before validating the urn: an unknown type (e.g. written by a newer
        // version before a rollback) must fail as a ValidationException, like an unknown aspect,
        // not as the IllegalArgumentException batch building treats as "skip silently".
        entitySpec(ValidationApiUtils.validateEntity(entityRegistry, this.urn.getEntityType()));
        log.debug("entity spec = {}", this.entitySpec);
        ValidationApiUtils.validateKeyEntityTypes(entityRegistry, this.urn);

        urn(ValidationApiUtils.validateUrn(entityRegistry, this.urn));
        log.debug("entity type = {}", this.urn.getEntityType());
      } else {
        urn(ValidationApiUtils.validateUrn(entityRegistry, this.urn));
        log.debug("entity type = {}", this.urn.getEntityType());

        entitySpec(ValidationApiUtils.validateEntity(entityRegistry, this.urn.getEntityType()));
        log.debug("entity spec = {}", this.entitySpec);
      }

      aspectSpec(ValidationApiUtils.validateAspect(this.entitySpec, this.aspectName));
      log.debug("aspect spec = {}", this.aspectSpec);

      if (this.systemMetadata == null) {
        // generate default
        systemMetadata(null);
      }
      this.systemMetadata = SystemMetadataUtils.setAspectModified(this.systemMetadata, auditStamp);
      if (this.genericJsonPatch != null
          && STRUCTURED_PROPERTIES_ASPECT_NAME.equals(this.aspectName)) {
        patch(
            PatchOperationUtils.translateClientPatch(
                this.aspectName, this.genericJsonPatch, this.auditStamp));
      }

      return new PatchItemImpl(
          this.urn,
          this.aspectName,
          this.systemMetadata,
          this.auditStamp,
          Objects.requireNonNull(this.patch),
          this.genericJsonPatch,
          this.metadataChangeProposal,
          this.entitySpec,
          this.aspectSpec);
    }

    public PatchItemImpl build(
        MetadataChangeProposal mcp, AuditStamp auditStamp, EntityRegistry entityRegistry) {

      // Validation includes: Urn, Entity, Aspect
      this.metadataChangeProposal = ValidationApiUtils.validateMCP(entityRegistry, mcp);
      this.urn = this.metadataChangeProposal.getEntityUrn(); // validation ensures existence
      this.auditStamp = auditStamp;
      this.aspectName = mcp.getAspectName();
      systemMetadata(mcp.getSystemMetadata());
      Pair<JsonPatch, Optional<GenericJsonPatch>> parsedJson =
          PatchOperationUtils.convertToJsonPatch(mcp, auditStamp);
      patch(parsedJson.getFirst());
      parsedJson.getSecond().ifPresent(generic -> this.genericJsonPatch = generic);

      entitySpec(entityRegistry.getEntitySpec(this.urn.getEntityType())); // prior validation
      aspectSpec(entitySpec.getAspectSpec(this.aspectName)); // prior validation

      return new PatchItemImpl(
          this.urn,
          this.aspectName,
          this.systemMetadata,
          this.auditStamp,
          this.patch,
          this.genericJsonPatch,
          this.metadataChangeProposal,
          this.entitySpec,
          this.aspectSpec);
    }
  }

  @Override
  public boolean isDatabaseDuplicateOf(BatchItem other) {
    return equals(other);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    PatchItemImpl that = (PatchItemImpl) o;
    return urn.equals(that.urn)
        && aspectName.equals(that.aspectName)
        && Objects.equals(systemMetadata, that.systemMetadata)
        && auditStamp.equals(that.auditStamp)
        && patch.equals(that.patch)
        && Objects.equals(genericJsonPatch, that.genericJsonPatch);
  }

  @Override
  public int hashCode() {
    return Objects.hash(urn, aspectName, systemMetadata, auditStamp, patch, genericJsonPatch);
  }

  @Override
  public String toString() {
    return "PatchBatchItem{"
        + "urn="
        + urn
        + ", aspectName='"
        + aspectName
        + '\''
        + ", systemMetadata="
        + systemMetadata
        + ", patch="
        + patch
        + '}';
  }
}
