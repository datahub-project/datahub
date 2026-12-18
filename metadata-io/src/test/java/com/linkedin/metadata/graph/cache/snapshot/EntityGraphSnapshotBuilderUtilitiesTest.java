package com.linkedin.metadata.graph.cache.snapshot;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.GraphEdgeTriplet;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.ResolvedGraphEdge;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.utils.SearchResultUtils;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class EntityGraphSnapshotBuilderUtilitiesTest {

  @Test
  public void extractRelatedUrnReadsDirectExtraField() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(new StringMap(java.util.Map.of("parentDomain", "urn:li:domain:root")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "parentDomain"),
        List.of("urn:li:domain:root"));
  }

  @Test
  public void extractRelatedUrnReadsLeafAndKeywordFields() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(java.util.Map.of("parentDomain.keyword", "urn:li:domain:root")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "domains.parentDomain"),
        List.of("urn:li:domain:root"));
  }

  @Test
  public void extractRelatedUrnStripsQuotesAndReturnsNullWhenMissing() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(java.util.Map.of("parentDomain", "\"urn:li:domain:root\"")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "parentDomain"),
        List.of("urn:li:domain:root"));
    assertTrue(EntityGraphSnapshotBuilder.extractRelatedUrns(entity, null).isEmpty());
    assertTrue(
        EntityGraphSnapshotBuilder.extractRelatedUrns(
                new SearchEntity().setEntity(UrnUtils.getUrn("urn:li:domain:child")),
                "parentDomain")
            .isEmpty());
  }

  @Test
  public void extractRelatedUrnTreatsJsonNullAndGarbageAsAbsent() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:foo:a"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "related", "null", "related.keyword", "\"null\"", "other", "not-a-urn")));

    assertTrue(EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "related").isEmpty());
    assertTrue(EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "other").isEmpty());
  }

  @Test
  public void extractRelatedUrnReadsGenericRelatedField() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:foo:a"))
            .setExtraFields(new StringMap(java.util.Map.of("related", "urn:li:foo:b")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "related"), List.of("urn:li:foo:b"));
  }

  @Test
  public void extractRelatedUrnsReadsEveryUrnOfAnArrayField() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:dataProduct:p"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "domains",
                        "[\"urn:li:domain:a\",\"not-a-urn\",null,\"urn:li:domain:b\"]")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "domains"),
        List.of("urn:li:domain:a", "urn:li:domain:b"));
  }

  @Test
  public void extractRelatedUrnsUnescapesASingleUrnLikeAnArrayElement() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "parentDomain",
                        "\"urn:li:domain:a\\\\b\"",
                        "domains",
                        "[\"urn:li:domain:a\\\\b\"]")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "parentDomain"),
        List.of("urn:li:domain:a\\b"));
    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "domains"),
        List.of("urn:li:domain:a\\b"));
  }

  @Test
  public void extractRelatedUrnsTreatsEmptyAndBrokenArraysAsAbsent() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:dataProduct:p"))
            .setExtraFields(new StringMap(java.util.Map.of("domains", "[]", "other", "[\"urn")));

    assertTrue(EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "domains").isEmpty());
    assertTrue(EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "other").isEmpty());
  }

  @Test
  public void relatedUrnReadsTheV3AspectCopyWhenTheRootIsNull() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "parentDomain",
                        "null",
                        "_aspects",
                        "{\"domainProperties\":{\"parentDomain\":\"urn:li:domain:root\"}}")));

    assertEquals(
        EntityGraphSnapshotBuilder.relatedUrns(entity, parentDomainEdge()),
        List.of("urn:li:domain:root"));
  }

  @Test
  public void relatedUrnPrefersTheRootValue() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "parentDomain",
                        "\"urn:li:domain:root\"",
                        "_aspects",
                        "{\"domainProperties\":{\"parentDomain\":\"urn:li:domain:other\"}}")));

    assertEquals(
        EntityGraphSnapshotBuilder.relatedUrns(entity, parentDomainEdge()),
        List.of("urn:li:domain:root"));
  }

  @Test
  public void relatedUrnIgnoresAnotherAspectsCopyAndUnparsableAspects() {
    SearchEntity otherAspect =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "_aspects",
                        "{\"glossaryNodeInfo\":{\"parentDomain\":\"urn:li:domain:root\"}}")));
    SearchEntity garbage =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(new StringMap(java.util.Map.of("_aspects", "{not json")));

    assertTrue(EntityGraphSnapshotBuilder.relatedUrns(otherAspect, parentDomainEdge()).isEmpty());
    assertTrue(EntityGraphSnapshotBuilder.relatedUrns(garbage, parentDomainEdge()).isEmpty());
  }

  @Test
  public void relatedUrnsReadsAnArrayFromTheV3AspectCopy() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:dataProduct:p"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "domains",
                        "null",
                        "_aspects",
                        "{\"domains\":{\"domains\":[\"urn:li:domain:a\",\"urn:li:domain:b\"]}}")));
    assertEquals(
        EntityGraphSnapshotBuilder.relatedUrns(entity, domainsEdge()),
        List.of("urn:li:domain:a", "urn:li:domain:b"));
  }

  @Test
  public void relatedUrnsReadsTheV3AspectCopyFromASearchHitSource() {
    // A Search V3 hit as the backend returns it for the requested fields: the root is null and the
    // aspect copy is a nested object, not a dotted key.
    Map<String, Object> source = new HashMap<>();
    source.put("urn", "urn:li:dataProduct:p");
    source.put("domains", null);
    source.put(
        "_aspects",
        Map.of("domains", Map.of("domains", List.of("urn:li:domain:a", "urn:li:domain:b"))));
    ResolvedGraphEdge edge = domainsEdge();
    List<String> requested = List.of("domains", EntityGraphSnapshotBuilder.storedFieldPath(edge));
    ObjectMapper mapper = new ObjectMapper();

    // Extra fields that hold only the requested keys.
    SearchEntity requestedOnly =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:dataProduct:p"))
            .setExtraFields(SearchResultUtils.toExtraFields(mapper, source, requested));
    // Extra fields that hold every fetched source field.
    SearchEntity allFetched =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:dataProduct:p"))
            .setExtraFields(SearchResultUtils.toExtraFields(mapper, source));

    List<String> expected = List.of("urn:li:domain:a", "urn:li:domain:b");
    assertEquals(EntityGraphSnapshotBuilder.relatedUrns(requestedOnly, edge), expected);
    assertEquals(EntityGraphSnapshotBuilder.relatedUrns(allFetched, edge), expected);
  }

  @Test
  public void relatedUrnsIsEmptyWithoutExtraFieldsOrAStoredFieldPath() {
    SearchEntity noExtraFields =
        new SearchEntity().setEntity(UrnUtils.getUrn("urn:li:domain:child"));
    SearchEntity withAspectCopy =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(
                    Map.of(
                        "_aspects",
                        "{\"domainProperties\":{\"parentDomain\":\"urn:li:domain:root\"}}")));

    assertTrue(EntityGraphSnapshotBuilder.relatedUrns(noExtraFields, parentDomainEdge()).isEmpty());
    assertTrue(
        EntityGraphSnapshotBuilder.relatedUrns(withAspectCopy, parentDomainEdge("")).isEmpty());
  }

  @Test
  public void storedFieldPathNamesTheAspectCopy() {
    assertEquals(
        EntityGraphSnapshotBuilder.storedFieldPath(parentDomainEdge()),
        "_aspects.domainProperties.parentDomain");
    assertNull(EntityGraphSnapshotBuilder.storedFieldPath(parentDomainEdge("")));
  }

  private static ResolvedGraphEdge domainsEdge() {
    return ResolvedGraphEdge.builder()
        .triplet(
            GraphEdgeTriplet.builder()
                .sourceEntityType("dataProduct")
                .destinationEntityType("domain")
                .relationshipType("AssociatedWith")
                .build())
        .aspectName("domains")
        .searchField("domains")
        .searchable(true)
        .graphDirection(RelationshipDirection.OUTGOING)
        .build();
  }

  private static ResolvedGraphEdge parentDomainEdge() {
    return parentDomainEdge("domainProperties");
  }

  private static ResolvedGraphEdge parentDomainEdge(String aspectName) {
    return ResolvedGraphEdge.builder()
        .triplet(
            GraphEdgeTriplet.builder()
                .sourceEntityType("domain")
                .destinationEntityType("domain")
                .relationshipType("IsPartOf")
                .build())
        .aspectName(aspectName)
        .searchField("parentDomain")
        .searchable(true)
        .graphDirection(RelationshipDirection.OUTGOING)
        .build();
  }

  @Test
  public void topologyFingerprintIsStableAndOrderIndependent() {
    List<EntityGraphSnapshot.DirectedEdge> edgesA =
        List.of(
            EntityGraphSnapshot.DirectedEdge.builder()
                .sourceUrn("urn:li:domain:b")
                .destinationUrn("urn:li:domain:a")
                .relationshipType("IsPartOf")
                .build(),
            EntityGraphSnapshot.DirectedEdge.builder()
                .sourceUrn("urn:li:domain:c")
                .destinationUrn("urn:li:domain:b")
                .relationshipType("IsPartOf")
                .build());
    List<EntityGraphSnapshot.DirectedEdge> edgesB = List.of(edgesA.get(1), edgesA.get(0));

    String fpA = EntityGraphSnapshotBuilder.topologyFingerprint(edgesA);
    String fpB = EntityGraphSnapshotBuilder.topologyFingerprint(edgesB);

    assertEquals(fpA.length(), 32);
    assertEquals(fpA, fpB);
    assertNotEquals(fpA, EntityGraphSnapshotBuilder.topologyFingerprint(List.of()));
  }
}
