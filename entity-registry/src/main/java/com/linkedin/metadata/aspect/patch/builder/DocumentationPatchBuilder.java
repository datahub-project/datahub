package com.linkedin.metadata.aspect.patch.builder;

import static com.fasterxml.jackson.databind.node.JsonNodeFactory.instance;
import static com.linkedin.metadata.Constants.DOCUMENTATION_ASPECT_NAME;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.DocumentationAssociation;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import org.apache.commons.lang3.tuple.ImmutableTriple;

public class DocumentationPatchBuilder
    extends AbstractMultiFieldPatchBuilder<DocumentationPatchBuilder> {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final String DEFAULT_ACTOR = "urn:li:corpuser:datahub";
  private static final String BASE_PATH = "/documentations/";
  private static final String DOCUMENTATION_KEY = "documentation";
  private static final String ATTRIBUTION_SOURCE_KEY = "attribution\u241fsource";

  public DocumentationPatchBuilder addDocumentation(@Nonnull String documentation) {
    ObjectNode value = instance.objectNode();
    value.put(DOCUMENTATION_KEY, documentation);
    pathValues.add(ImmutableTriple.of(PatchOperationType.ADD.getValue(), BASE_PATH, value));
    return this;
  }

  /**
   * Adds or replaces the entry for {@code attributionSource}, attributed to {@code
   * urn:li:corpuser:datahub} at the current time. Use {@link
   * #addDocumentation(DocumentationAssociation)} to set the actor and time.
   */
  public DocumentationPatchBuilder addDocumentation(
      @Nonnull String documentation, @Nonnull Urn attributionSource) {
    return addDocumentation(
        new DocumentationAssociation()
            .setDocumentation(documentation)
            .setAttribution(
                new MetadataAttribution()
                    .setTime(System.currentTimeMillis())
                    .setActor(UrnUtils.getUrn(DEFAULT_ACTOR))
                    .setSource(attributionSource)));
  }

  /**
   * Adds or replaces the entry for the association's attribution source. The whole entry is sent,
   * attribution included: the patch template keys the entries by {@code attribution.source} and
   * cannot rebuild a nested key, so an entry sent without its attribution could not be found by the
   * next patch from the same source.
   */
  public DocumentationPatchBuilder addDocumentation(@Nonnull DocumentationAssociation association) {
    if (!association.hasAttribution() || !association.getAttribution().hasSource()) {
      throw new IllegalArgumentException(
          "A documentation entry needs an attribution source to be patched by source");
    }
    ObjectNode value;
    try {
      value = (ObjectNode) OBJECT_MAPPER.readTree(RecordUtils.toJsonString(association));
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("Unable to serialize documentation association", e);
    }
    pathValues.add(
        ImmutableTriple.of(
            PatchOperationType.ADD.getValue(),
            BASE_PATH + encodeValue(association.getAttribution().getSource().toString()),
            value));
    return this;
  }

  /** Removes all documentation entries. */
  public DocumentationPatchBuilder removeDocumentation() {
    pathValues.add(
        ImmutableTriple.of(PatchOperationType.REMOVE.getValue(), "/documentations", null));
    return this;
  }

  /** Removes the entry for a specific source. */
  public DocumentationPatchBuilder removeDocumentation(@Nonnull Urn attributionSource) {
    String path = BASE_PATH + encodeValue(attributionSource.toString());
    pathValues.add(ImmutableTriple.of(PatchOperationType.REMOVE.getValue(), path, null));
    return this;
  }

  @Override
  protected Map<String, List<String>> getArrayPrimaryKeys() {
    return Collections.singletonMap(
        "documentations", Collections.singletonList(ATTRIBUTION_SOURCE_KEY));
  }

  @Override
  protected String getAspectName() {
    return DOCUMENTATION_ASPECT_NAME;
  }

  @Override
  protected String getEntityType() {
    if (this.targetEntityUrn == null) {
      throw new IllegalStateException(
          "Target Entity Urn must be set to determine entity type before building Patch.");
    }
    return this.targetEntityUrn.getEntityType();
  }
}
