package com.mycompany.cascade;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.ByteString;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Turns "source carried tag T onto these targets before, and tag T' onto these targets now" into
 * globalTags patches on the targets.
 *
 * <p>Each association is keyed by (attribution source, tag), so removing it never takes away the
 * same tag added by a user or by another source. The added value carries a full {@code attribution}
 * (time, actor, source): the source in the patch path alone is not stored, and an association
 * stored without it can never be matched for removal.
 */
final class TagCascadePatches {

  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final String GLOBAL_TAGS = "globalTags";
  // Same keys GlobalTagsPatchBuilder uses for attributed tags; U+241F separates nested fields.
  private static final String ATTRIBUTION_SOURCE_KEY = "attribution␟source";

  private TagCascadePatches() {}

  @Nonnull
  static List<MCPItem> diff(
      @Nonnull Urn source,
      @Nullable Urn previousTag,
      @Nonnull Set<Urn> previousTargets,
      @Nullable Urn currentTag,
      @Nonnull Set<Urn> currentTargets,
      @Nonnull MCLItem trigger,
      @Nonnull RetrieverContext retrieverContext) {
    Set<Urn> touched = new LinkedHashSet<>(previousTargets);
    touched.addAll(currentTargets);

    List<MCPItem> patches = new ArrayList<>();
    for (Urn target : touched) {
      ArrayNode ops = MAPPER.createArrayNode();
      boolean keep = currentTag != null && currentTargets.contains(target);
      boolean hadIt = previousTag != null && previousTargets.contains(target);
      if (hadIt && !(keep && Objects.equals(previousTag, currentTag))) {
        ops.add(op("remove", source, previousTag, null));
      }
      if (keep) {
        ops.add(op("add", source, currentTag, value(source, currentTag, trigger.getAuditStamp())));
      }
      if (!ops.isEmpty()) {
        patches.add(
            PatchItemImpl.builder()
                .build(
                    proposal(target, ops),
                    trigger.getAuditStamp(),
                    retrieverContext.getAspectRetriever().getEntityRegistry()));
      }
    }
    return patches;
  }

  @Nonnull
  private static ObjectNode op(
      @Nonnull String op, @Nonnull Urn source, @Nonnull Urn tag, @Nullable ObjectNode value) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("op", op);
    node.put("path", "/tags/" + pointer(source) + "/" + pointer(tag));
    if (value != null) {
      node.set("value", value);
    }
    return node;
  }

  @Nonnull
  private static ObjectNode value(@Nonnull Urn source, @Nonnull Urn tag, AuditStamp stamp) {
    ObjectNode value = MAPPER.createObjectNode();
    value.put("tag", tag.toString());
    ObjectNode attribution = value.putObject("attribution");
    attribution.put("time", stamp.getTime());
    attribution.put("actor", stamp.getActor().toString());
    attribution.put("source", source.toString());
    return value;
  }

  @Nonnull
  private static MetadataChangeProposal proposal(@Nonnull Urn target, @Nonnull ArrayNode ops) {
    ObjectNode patch = MAPPER.createObjectNode();
    patch.putObject("arrayPrimaryKeys").putArray("tags").add(ATTRIBUTION_SOURCE_KEY).add("tag");
    patch.set("patch", ops);
    return new MetadataChangeProposal()
        .setEntityUrn(target)
        .setEntityType(target.getEntityType())
        .setChangeType(ChangeType.PATCH)
        .setAspectName(GLOBAL_TAGS)
        .setAspect(
            new GenericAspect()
                .setContentType("application/json")
                .setValue(ByteString.copyString(patch.toString(), StandardCharsets.UTF_8)));
  }

  /** JSON Pointer escaping (RFC 6901) for a urn used as a path segment. */
  @Nonnull
  private static String pointer(@Nonnull Urn urn) {
    return urn.toString().replace("~", "~0").replace("/", "~1");
  }
}
