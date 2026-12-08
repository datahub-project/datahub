package com.linkedin.metadata.graph.cache.snapshot;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.GraphEdgeTriplet;
import com.linkedin.metadata.graph.cache.config.EntityGraphModel.ResolvedGraphEdge;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.search.SearchEntity;
import java.util.List;
import org.testng.annotations.Test;

public class EntityGraphSnapshotBuilderUtilitiesTest {

  @Test
  public void extractRelatedUrnReadsDirectExtraField() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(new StringMap(java.util.Map.of("parentDomain", "urn:li:domain:root")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrn(entity, "parentDomain"), "urn:li:domain:root");
  }

  @Test
  public void extractRelatedUrnReadsLeafAndKeywordFields() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(java.util.Map.of("parentDomain.keyword", "urn:li:domain:root")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrn(entity, "domains.parentDomain"),
        "urn:li:domain:root");
  }

  @Test
  public void extractRelatedUrnStripsQuotesAndReturnsNullWhenMissing() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:domain:child"))
            .setExtraFields(
                new StringMap(java.util.Map.of("parentDomain", "\"urn:li:domain:root\"")));

    assertEquals(
        EntityGraphSnapshotBuilder.extractRelatedUrn(entity, "parentDomain"), "urn:li:domain:root");
    assertNull(EntityGraphSnapshotBuilder.extractRelatedUrn(entity, null));
    assertNull(
        EntityGraphSnapshotBuilder.extractRelatedUrn(
            new SearchEntity().setEntity(UrnUtils.getUrn("urn:li:domain:child")), "parentDomain"));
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

    assertNull(EntityGraphSnapshotBuilder.extractRelatedUrn(entity, "related"));
    assertNull(EntityGraphSnapshotBuilder.extractRelatedUrn(entity, "other"));
  }

  @Test
  public void extractRelatedUrnReadsGenericRelatedField() {
    SearchEntity entity =
        new SearchEntity()
            .setEntity(UrnUtils.getUrn("urn:li:foo:a"))
            .setExtraFields(new StringMap(java.util.Map.of("related", "urn:li:foo:b")));

    assertEquals(EntityGraphSnapshotBuilder.extractRelatedUrn(entity, "related"), "urn:li:foo:b");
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
        EntityGraphSnapshotBuilder.relatedUrn(entity, parentDomainEdge()), "urn:li:domain:root");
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
        EntityGraphSnapshotBuilder.relatedUrn(entity, parentDomainEdge()), "urn:li:domain:root");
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

    assertNull(EntityGraphSnapshotBuilder.relatedUrn(otherAspect, parentDomainEdge()));
    assertNull(EntityGraphSnapshotBuilder.relatedUrn(garbage, parentDomainEdge()));
  }

  @Test
  public void storedFieldPathNamesTheAspectCopy() {
    assertEquals(
        EntityGraphSnapshotBuilder.storedFieldPath(parentDomainEdge()),
        "_aspects.domainProperties.parentDomain");
    assertNull(EntityGraphSnapshotBuilder.storedFieldPath(parentDomainEdge("")));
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
