package com.linkedin.metadata.graph.cache.snapshot;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.utils.SearchResultUtils;
import java.util.List;
import org.testng.annotations.Test;

public class EntityGraphSnapshotBuilderUtilitiesTest {

  @Test
  public void extractRelatedUrnsReadsArrayFieldFromSearchSource() {
    // Array-typed searchable fields (e.g. Domains.domains) are indexed as JSON arrays even with a
    // single value, and fetchExtraFields serializes them as such.
    StringMap extraFields =
        SearchResultUtils.toExtraFields(
            new ObjectMapper(),
            java.util.Map.of("domains", List.of("urn:li:domain:finance")),
            List.of("domains"));
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:dataProduct:orders"))
            .setExtraFields(extraFields);

    assertEquals(extraFields.get("domains"), "[\"urn:li:domain:finance\"]");
    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "domains"),
        List.of("urn:li:domain:finance"));
  }

  @Test
  public void extractRelatedUrnsReturnsEveryArrayElement() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:dataProduct:orders"))
            .setExtraFields(
                new StringMap(
                    java.util.Map.of(
                        "domains",
                        "[\"urn:li:domain:finance\",\"not-a-urn\",null,1,\"urn:li:domain:sales\"]",
                        "empty",
                        "[]",
                        "broken",
                        "[\"urn:li:domain:finance\"")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "domains"),
        List.of("urn:li:domain:finance", "urn:li:domain:sales"));
    assertTrue(EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "empty").isEmpty());
    assertTrue(EntityGraphSnapshotBuilder.extractRelatedUrns(entity, "broken").isEmpty());
  }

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
  public void extractRelatedUrnStripsQuotesAndReturnsEmptyWhenMissing() {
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
