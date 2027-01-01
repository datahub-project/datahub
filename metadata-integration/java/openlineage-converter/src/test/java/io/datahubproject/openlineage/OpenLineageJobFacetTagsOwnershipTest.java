package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.FabricType;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.Owner;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipSourceType;
import com.linkedin.common.OwnershipType;
import com.linkedin.data.codec.JacksonDataCodec;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.openlineage.config.DatahubOpenlineageConfig;
import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import io.datahubproject.openlineage.dataset.DatahubJob;
import io.openlineage.client.OpenLineage;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Reproduces issue #14458: a standard OpenLineage event carrying a {@code TagsJobFacet} and {@code
 * OwnershipJobFacet} on the job (as sent to the REST endpoint) should surface those tags and owners
 * on the resulting DataJob. Previously tags were only read from the Airflow run facet and emitted
 * on the DataFlow, and ownership was computed but never emitted at all.
 */
public class OpenLineageJobFacetTagsOwnershipTest {

  private static final URI PRODUCER =
      URI.create("https://github.com/OpenLineage/OpenLineage/evaluation/openlineage-examples");
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private static DatahubOpenlineageConfig config(boolean usePatch) {
    return DatahubOpenlineageConfig.builder()
        .fabricType(FabricType.PROD)
        .orchestrator("spark")
        .usePatch(usePatch)
        .build();
  }

  private static List<MetadataChangeProposal> convert(String ownerType, boolean usePatch)
      throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);

    OpenLineage.TagsJobFacet tagsFacet =
        ol.newTagsJobFacetBuilder()
            .tags(
                Arrays.asList(
                    ol.newTagsJobFacetFieldsBuilder()
                        .key("environment")
                        .value("production")
                        .source("CONFIG")
                        .build(),
                    ol.newTagsJobFacetFieldsBuilder()
                        .key("team")
                        .value("data-engineering")
                        .source("CONFIG")
                        .build()))
            .build();

    OpenLineage.OwnershipJobFacet ownershipFacet =
        ol.newOwnershipJobFacetBuilder()
            .owners(
                Collections.singletonList(
                    ol.newOwnershipJobFacetOwnersBuilder().name("jdoe").type(ownerType).build()))
            .build();

    OpenLineage.RunEvent event =
        ol.newRunEventBuilder()
            .eventTime(ZonedDateTime.now())
            .eventType(OpenLineage.RunEvent.EventType.COMPLETE)
            .run(ol.newRunBuilder().runId(UUID.randomUUID()).build())
            .job(
                ol.newJobBuilder()
                    .namespace("open_lineage_examples")
                    .name("minimal_job")
                    .facets(
                        ol.newJobFacetsBuilder().tags(tagsFacet).ownership(ownershipFacet).build())
                    .build())
            .inputs(Collections.emptyList())
            .outputs(Collections.emptyList())
            .build();

    DatahubOpenlineageConfig config = config(usePatch);
    return OpenLineageToDataHub.convertRunEventToJob(event, config).toMcps(config);
  }

  /**
   * A producer that sends an owner with no name -- redaction, or an unset Airflow owner -- would
   * otherwise mint urn:li:corpuser: with no identity behind it. The dataset ownership path already
   * skipped these; the job path did not.
   */
  @Test
  public void jobOwnersWithoutANameAreSkipped() throws Exception {
    OpenLineage ol = new OpenLineage(PRODUCER);
    OpenLineage.OwnershipJobFacet ownershipFacet =
        ol.newOwnershipJobFacetBuilder()
            .owners(
                Arrays.asList(
                    ol.newOwnershipJobFacetOwnersBuilder().name("  ").type("DEVELOPER").build(),
                    ol.newOwnershipJobFacetOwnersBuilder()
                        .name(" jdoe ")
                        .type("DEVELOPER")
                        .build()))
            .build();
    OpenLineage.RunEvent event =
        ol.newRunEventBuilder()
            .eventTime(ZonedDateTime.now())
            .eventType(OpenLineage.RunEvent.EventType.COMPLETE)
            .run(ol.newRunBuilder().runId(UUID.randomUUID()).build())
            .job(
                ol.newJobBuilder()
                    .namespace("open_lineage_examples")
                    .name("minimal_job")
                    .facets(ol.newJobFacetsBuilder().ownership(ownershipFacet).build())
                    .build())
            .inputs(Collections.emptyList())
            .outputs(Collections.emptyList())
            .build();

    DatahubJob job = OpenLineageToDataHub.convertRunEventToJob(event, config(false));

    assertEquals(job.getJobOwnership().getOwners().size(), 1, "the blank owner should be dropped");
    // The surviving name is also trimmed, so it matches the same user written by any other source.
    assertEquals(
        job.getJobOwnership().getOwners().get(0).getOwner().toString(), "urn:li:corpuser:jdoe");
  }

  private static MetadataChangeProposal dataJobAspect(
      List<MetadataChangeProposal> mcps, String aspectName) {
    List<MetadataChangeProposal> matches =
        mcps.stream()
            .filter(m -> "dataJob".equals(m.getEntityType()))
            .filter(m -> aspectName.equals(m.getAspectName()))
            .collect(Collectors.toList());
    assertEquals(matches.size(), 1, "expected exactly one DataJob " + aspectName + " MCP");
    return matches.get(0);
  }

  private static String payload(MetadataChangeProposal mcp) {
    return mcp.getAspect().getValue().asString(StandardCharsets.UTF_8);
  }

  // Patch payloads are either a bare op array or a {"arrayPrimaryKeys", "patch"} envelope.
  private static List<JsonNode> patchOps(MetadataChangeProposal mcp) throws Exception {
    JsonNode root = MAPPER.readTree(payload(mcp));
    JsonNode ops = root.isArray() ? root : root.get("patch");
    List<JsonNode> out = new ArrayList<>();
    ops.forEach(out::add);
    return out;
  }

  private static Owner upsertedOwner(String ownerType) throws Exception {
    MetadataChangeProposal mcp = dataJobAspect(convert(ownerType, false), "ownership");
    assertEquals(mcp.getChangeType(), ChangeType.UPSERT);
    Ownership ownership = new Ownership(new JacksonDataCodec().stringToMap(payload(mcp)));
    assertEquals(ownership.getOwners().size(), 1);
    return ownership.getOwners().get(0);
  }

  @Test
  public void tagsJobFacetIsPatchedOntoTheDataJob() throws Exception {
    MetadataChangeProposal mcp = dataJobAspect(convert("DEVELOPER", true), "globalTags");
    assertEquals(mcp.getChangeType(), ChangeType.PATCH);

    Set<String> addedTags = new HashSet<>();
    for (JsonNode op : patchOps(mcp)) {
      assertEquals(op.get("op").asText(), "add");
      addedTags.add(op.get("value").get("tag").asText());
    }
    // key:value naming; colon in the tag name must survive TagUrn construction.
    assertEquals(
        addedTags,
        new HashSet<>(
            Arrays.asList(
                "urn:li:tag:environment:production", "urn:li:tag:team:data-engineering")));
  }

  @Test
  public void tagsJobFacetIsUpsertedOntoTheDataJobWithoutPatch() throws Exception {
    MetadataChangeProposal mcp = dataJobAspect(convert("DEVELOPER", false), "globalTags");
    assertEquals(mcp.getChangeType(), ChangeType.UPSERT);

    GlobalTags tags = new GlobalTags(new JacksonDataCodec().stringToMap(payload(mcp)));
    Set<String> tagUrns =
        tags.getTags().stream().map(t -> t.getTag().toString()).collect(Collectors.toSet());
    assertEquals(
        tagUrns,
        new HashSet<>(
            Arrays.asList(
                "urn:li:tag:environment:production", "urn:li:tag:team:data-engineering")));
  }

  @Test
  public void ownershipJobFacetIsPatchedOntoTheDataJobWithSource() throws Exception {
    MetadataChangeProposal mcp = dataJobAspect(convert("DEVELOPER", true), "ownership");
    assertEquals(mcp.getChangeType(), ChangeType.PATCH);

    List<JsonNode> ops = patchOps(mcp);
    assertEquals(ops.size(), 1);
    JsonNode op = ops.get(0);
    assertEquals(op.get("op").asText(), "add");
    JsonNode value = op.get("value");
    assertEquals(value.get("owner").asText(), "urn:li:corpuser:jdoe");
    assertEquals(value.get("type").asText(), OwnershipType.DEVELOPER.toString());
    assertNotNull(value.get("source"), "owner source must be carried on the patch: " + value);
    assertEquals(value.get("source").get("type").asText(), OwnershipSourceType.SERVICE.toString());
  }

  @Test
  public void ownershipJobFacetIsUpsertedOntoTheDataJobWithoutPatch() throws Exception {
    Owner owner = upsertedOwner("DEVELOPER");
    assertEquals(owner.getOwner().toString(), "urn:li:corpuser:jdoe");
    assertEquals(owner.getType(), OwnershipType.DEVELOPER);
    assertTrue(owner.hasSource());
    assertEquals(owner.getSource().getType(), OwnershipSourceType.SERVICE);
  }

  @DataProvider
  public Object[][] ownerTypes() {
    return new Object[][] {
      {"DATA_STEWARD", OwnershipType.DATA_STEWARD},
      {"producer", OwnershipType.PRODUCER},
      {"not_a_real_type", OwnershipType.TECHNICAL_OWNER},
      {"", OwnershipType.TECHNICAL_OWNER},
      {null, OwnershipType.TECHNICAL_OWNER},
      // $UNKNOWN fails validation and CUSTOM needs a typeUrn the facet cannot supply.
      {"$UNKNOWN", OwnershipType.TECHNICAL_OWNER},
      {"CUSTOM", OwnershipType.TECHNICAL_OWNER},
    };
  }

  @Test(dataProvider = "ownerTypes")
  public void ownerTypeIsMappedOntoADataHubOwnershipType(
      String openLineageType, OwnershipType expected) throws Exception {
    assertEquals(upsertedOwner(openLineageType).getType(), expected);
  }
}
