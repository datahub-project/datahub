package com.linkedin.metadata.entity.ebean.batch;

import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.util.exception.ModelConversionException;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.patch.template.common.GenericPatchTemplate;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import jakarta.json.JsonException;
import jakarta.json.JsonPatch;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Getter;
import lombok.Setter;
import lombok.SneakyThrows;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Getter
@Builder(toBuilder = true)
public class ChangeItemImpl implements ChangeMCP {
  public static ChangeItemImpl fromPatch(
      @Nonnull Urn urn,
      @Nonnull AspectSpec aspectSpec,
      @Nullable RecordTemplate recordTemplate,
      GenericPatchTemplate<? extends RecordTemplate> genericPatchTemplate,
      @Nonnull JsonPatch jsonPatch,
      @Nonnull MetadataChangeProposal metadataChangeProposal,
      @Nullable SystemMetadata systemMetadata,
      @Nonnull AuditStamp auditStamp,
      AspectRetriever aspectRetriever) {
    // Keep the source PATCH MCP, as the template patch path does: its headers carry write
    // preconditions (If-Version-Match, If-Unmodified-Since, ...) that pre-commit validators read.
    ChangeItemImplBuilder builder =
        ChangeItemImpl.builder()
            .urn(urn)
            .auditStamp(auditStamp)
            .aspectName(aspectSpec.getName())
            .metadataChangeProposal(metadataChangeProposal)
            .systemMetadata(systemMetadata);

    RecordTemplate currentValue =
        recordTemplate != null ? recordTemplate : genericPatchTemplate.getDefault();

    try {
      builder.recordTemplate(genericPatchTemplate.applyPatch(currentValue, jsonPatch));
    } catch (IOException | RuntimeException e) {
      throw patchNotApplicable(e, aspectSpec, urn);
    }

    return builder.build(aspectRetriever);
  }

  /**
   * A patch that does not apply to the value (a missing path, an index out of range, an unsupported
   * op) is the caller's error, so it becomes an {@link IllegalArgumentException}, which the APIs
   * report as a bad request. Anything else is rethrown. Only the root cause's message is kept:
   * outer messages can quote the whole stored aspect.
   */
  private static RuntimeException patchNotApplicable(
      @Nonnull Exception e, @Nonnull AspectSpec aspectSpec, @Nonnull Urn urn) {
    Throwable root = e;
    while (root.getCause() != null && root.getCause() != root) {
      root = root.getCause();
    }
    if (root instanceof JsonException
        || root instanceof IOException
        || root instanceof IndexOutOfBoundsException
        || root instanceof IllegalArgumentException) {
      return new IllegalArgumentException(
          String.format(
              "Unable to apply patch to aspect %s of %s: %s",
              aspectSpec.getName(), urn, root.getMessage()));
    }
    return e instanceof RuntimeException ? (RuntimeException) e : new RuntimeException(e);
  }

  // type of change
  @Nonnull private final ChangeType changeType;

  // urn an urn associated with the new aspect
  @Nonnull private final Urn urn;

  // aspectName name of the aspect being inserted
  @Nonnull private final String aspectName;

  @Nonnull private final RecordTemplate recordTemplate;

  @Nonnull private SystemMetadata systemMetadata;

  @Nonnull private final AuditStamp auditStamp;

  @Nullable private final MetadataChangeProposal metadataChangeProposal;

  // derived
  @Nonnull private final EntitySpec entitySpec;
  @Nonnull private final AspectSpec aspectSpec;

  @Setter @Nullable private SystemAspect previousSystemAspect;
  @Setter @Nullable private ChangeMCP previousInBatch;
  @Setter private long nextAspectVersion;
  @Setter private boolean semanticNoOp;
  @Setter private int semanticNoOpStrategyMask;
  @Setter private long semanticNoOpProposedVersion;
  private final Map<String, String> headers;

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
      mcp.setAspect(GenericRecordUtils.serializeAspect(getRecordTemplate()));
      mcp.setSystemMetadata(getSystemMetadata());
      mcp.setEntityKeyAspect(
          GenericRecordUtils.serializeAspect(
              EntityKeyUtils.convertUrnToEntityKey(getUrn(), entitySpec.getKeyAspectSpec())));
      if (!headers.isEmpty()) {
        mcp.setHeaders(new StringMap(headers));
      }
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

  @Override
  public Map<String, String> getHeaders() {
    return Optional.ofNullable(metadataChangeProposal)
        .filter(MetadataChangeProposal::hasHeaders)
        .map(
            mcp ->
                mcp.getHeaders().entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)))
        .orElse(headers);
  }

  /** A copy whose aspect and system metadata hooks can change without changing this item's. */
  @SneakyThrows(CloneNotSupportedException.class)
  ChangeItemImpl copy() {
    return new ChangeItemImpl(
        changeType,
        urn,
        aspectName,
        recordTemplate.copy(),
        systemMetadata.copy(),
        auditStamp,
        metadataChangeProposal,
        entitySpec,
        aspectSpec,
        previousSystemAspect,
        previousInBatch,
        nextAspectVersion,
        semanticNoOp,
        semanticNoOpStrategyMask,
        semanticNoOpProposedVersion,
        headers);
  }

  public static class ChangeItemImplBuilder {

    // Ensure use of other builders
    private ChangeItemImpl build() {
      return null;
    }

    public ChangeItemImplBuilder systemMetadata(SystemMetadata systemMetadata) {
      this.systemMetadata = SystemMetadataUtils.generateSystemMetadataIfEmpty(systemMetadata);
      return this;
    }

    public ChangeItemImplBuilder changeType(ChangeType changeType) {
      this.changeType = validateOrDefaultChangeType(changeType);
      return this;
    }

    @SneakyThrows
    public ChangeItemImpl build(AspectRetriever aspectRetriever) {
      if (this.changeType == null) {
        changeType(null); // Apply change type default
      }

      // Apply empty headers
      if (this.headers == null) {
        this.headers = Map.of();
      }

      if (handling().toleratesUnknownEntityAspect()) {
        // Check the entity type before validating the urn: an unknown type (e.g. written by a newer
        // version before a rollback) must fail as a ValidationException, like an unknown aspect,
        // not as the IllegalArgumentException batch building treats as "skip silently".
        entitySpec(
            ValidationApiUtils.validateEntity(
                aspectRetriever.getEntityRegistry(), this.urn.getEntityType()));
        log.debug("entity spec = {}", this.entitySpec);
        ValidationApiUtils.validateKeyEntityTypes(aspectRetriever.getEntityRegistry(), this.urn);

        ValidationApiUtils.validateUrn(aspectRetriever.getEntityRegistry(), this.urn);
        log.debug("entity type = {}", this.urn.getEntityType());
      } else {
        ValidationApiUtils.validateUrn(aspectRetriever.getEntityRegistry(), this.urn);
        log.debug("entity type = {}", this.urn.getEntityType());

        entitySpec(
            ValidationApiUtils.validateEntity(
                aspectRetriever.getEntityRegistry(), this.urn.getEntityType()));
        log.debug("entity spec = {}", this.entitySpec);
      }

      aspectSpec(ValidationApiUtils.validateAspect(this.entitySpec, this.aspectName));
      log.debug("aspect spec = {}", this.aspectSpec);

      if (this.recordTemplate == null && this.metadataChangeProposal != null) {
        this.recordTemplate = convertToRecordTemplate(this.metadataChangeProposal, aspectSpec);
      }

      ValidationApiUtils.validateWrittenRecordTemplate(
          this.entitySpec, this.aspectSpec, this.urn, this.recordTemplate, aspectRetriever);

      if (this.systemMetadata == null) {
        // generate default
        systemMetadata(null);
      }
      // Stamp the server's current schema version so that write-path mutators
      // can skip migration for freshly-written aspects (stored version == current version).

      // Future addition: If clients can send the schema version that was used to produce the
      // aspect, in the system metadata,
      // it can allow the write Mutators to be used even for requests coming from the client.
      SystemMetadataUtils.setSchemaVersion(this.systemMetadata, this.aspectSpec.getSchemaVersion());
      this.systemMetadata = SystemMetadataUtils.setAspectModified(this.systemMetadata, auditStamp);

      return new ChangeItemImpl(
          this.changeType,
          this.urn,
          this.aspectName,
          this.recordTemplate,
          this.systemMetadata,
          this.auditStamp,
          this.metadataChangeProposal,
          this.entitySpec,
          this.aspectSpec,
          this.previousSystemAspect,
          this.previousInBatch,
          this.nextAspectVersion,
          this.semanticNoOp,
          this.semanticNoOpStrategyMask,
          this.semanticNoOpProposedVersion,
          this.headers);
    }

    public ChangeItemImpl build(
        MetadataChangeProposal mcp, AuditStamp auditStamp, AspectRetriever aspectRetriever) {

      // Validation includes: Urn, Entity, Aspect
      this.metadataChangeProposal =
          ValidationApiUtils.validateMCP(aspectRetriever.getEntityRegistry(), mcp);
      this.urn = this.metadataChangeProposal.getEntityUrn(); // validation ensures existence
      this.auditStamp = auditStamp;
      this.aspectName = mcp.getAspectName(); // prior validation
      changeType(mcp.getChangeType());
      this.systemMetadata = mcp.getSystemMetadata();
      this.headers = mcp.getHeaders();
      return build(aspectRetriever);
    }

    // specific to impl, other impls support PATCH, etc
    private static ChangeType validateOrDefaultChangeType(@Nullable ChangeType changeType) {
      final ChangeType finalChangeType = changeType == null ? ChangeType.UPSERT : changeType;
      if (!MCPItem.CHANGE_TYPES.contains(finalChangeType)) {
        throw new IllegalArgumentException(
            String.format("ChangeType %s not in %s", changeType, MCPItem.CHANGE_TYPES));
      }
      return finalChangeType;
    }

    private static RecordTemplate convertToRecordTemplate(
        MetadataChangeProposal mcp, AspectSpec aspectSpec) {

      if (mcp.getAspect() == null) {
        return null;
      }

      RecordTemplate aspect;
      try {
        aspect =
            GenericRecordUtils.deserializeAspect(
                mcp.getAspect().getValue(), mcp.getAspect().getContentType(), aspectSpec);
        ValidationApiUtils.validateTrimOrThrow(aspect);
      } catch (ModelConversionException e) {
        throw new RuntimeException(
            String.format(
                "Could not deserialize %s for aspect %s",
                mcp.getAspect().getValue(), mcp.getAspectName()));
      }
      return aspect;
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
    ChangeItemImpl that = (ChangeItemImpl) o;
    return urn.equals(that.urn)
        && aspectName.equals(that.aspectName)
        && changeType.equals(that.changeType)
        && Objects.equals(systemMetadata, that.systemMetadata)
        && Objects.equals(auditStamp, that.auditStamp)
        && DataTemplateUtil.areEqual(recordTemplate, that.recordTemplate);
  }

  @Override
  public int hashCode() {
    return Objects.hash(urn, aspectName, changeType, systemMetadata, auditStamp, recordTemplate);
  }

  @Override
  public String toString() {
    return "ChangeItemImpl{"
        + "changeType="
        + changeType
        + ", auditStamp="
        + auditStamp
        + ", systemMetadata="
        + systemMetadata
        + ", recordTemplate="
        + recordTemplate
        + ", aspectName='"
        + aspectName
        + '\''
        + ", urn="
        + urn
        + '}';
  }
}
