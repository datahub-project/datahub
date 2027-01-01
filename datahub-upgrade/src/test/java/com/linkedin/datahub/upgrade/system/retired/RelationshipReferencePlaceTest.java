package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.FIELDS;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.OWNED_BY;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.counts;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.edge;
import static com.linkedin.datahub.upgrade.system.retired.GraphEdgeReferenceLookupTest.run;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.common.Ownership;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.IncomingEdge;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.Pair;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RelationshipReferencePlaceTest {

  private static final String OWNERSHIP =
      "{\"owners\":[{\"owner\":\"urn:li:oldThing:a\",\"type\":\"TECHNICAL_OWNER\"},"
          + "{\"owner\":\"urn:li:corpuser:kept\",\"type\":\"TECHNICAL_OWNER\"}]}";

  private IncomingEdgeIndex index;
  private AspectDao aspectDao;
  private final Map<EntityAspectIdentifier, EntityAspect> rows = new HashMap<>();

  @BeforeMethod
  public void setup() {
    rows.clear();
    index = mock(IncomingEdgeIndex.class);
    aspectDao = mock(AspectDao.class);
    when(aspectDao.batchGet(any(), anySet(), eq(false)))
        .thenAnswer(
            invocation -> {
              Set<EntityAspectIdentifier> keys = invocation.getArgument(1);
              Map<EntityAspectIdentifier, EntityAspect> found = new HashMap<>();
              keys.forEach(
                  key -> {
                    if (rows.containsKey(key)) {
                      found.put(key, rows.get(key));
                    }
                  });
              return found;
            });
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testPassesEachSourcesAspectsOnceAcrossPages() {
    Pair inContainer = new Pair("dataset", "IsPartOf");
    when(index.count(any())).thenReturn(counts(4, OWNED_BY, 3, inContainer, 1));
    Map<String, Set<String>> removed = Map.of("dataset", Set.of("IsPartOf", "OwnedBy"));
    doAnswer(
            invocation -> {
              Consumer<List<IncomingEdge>> consumer = invocation.getArgument(3);
              consumer.accept(
                  List.of(edge("urn:li:dataset:a", OWNED_BY), edge("urn:li:dataset:b", OWNED_BY)));
              // b's edges run over into the next page.
              consumer.accept(
                  List.of(
                      edge("urn:li:dataset:b", inContainer), edge("urn:li:dataset:c", OWNED_BY)));
              consumer.accept(List.of());
              return null;
            })
        .when(index)
        .forEachPage(any(), eq(removed), eq(RetiredPaging.PAGE_SIZE), any());
    List<Set<String>> pages = new ArrayList<>();

    place(true)
        .forEachCandidatePage(
            run(true),
            page -> {
              Set<String> candidates = new HashSet<>();
              page.forEach(candidate -> candidates.add(candidate.toString()));
              pages.add(candidates);
            });

    assertEquals(
        pages,
        List.of(
            Set.of("urn:li:dataset:a ownership"),
            Set.of(
                "urn:li:dataset:b ownership",
                "urn:li:dataset:b container",
                "urn:li:dataset:b semanticModelProperties"),
            Set.of("urn:li:dataset:c ownership")));
  }

  @Test
  public void testOnlyThePairsTheCleanupRemovesArePaged() {
    when(index.count(any())).thenReturn(counts(4, OWNED_BY, 3, new Pair("dataset", "IsPartOf"), 1));

    place(true).forEachCandidatePage(run(false), page -> {});

    verify(index).forEachPage(any(), eq(Map.of("dataset", Set.of("OwnedBy"))), anyInt(), any());
  }

  @Test
  public void testFindsNothingWhenTheGraphIsNotOnElasticsearch() {
    List<AspectRef> candidates = new ArrayList<>();

    place(false).forEachCandidatePage(run(false), candidates::addAll);

    assertTrue(candidates.isEmpty());
    verify(index, never()).count(any());
  }

  @Test
  public void testAListOfTheTypesUrnsIsEdited() {
    row("urn:li:dataset:a", "ownership", OWNERSHIP);
    row("urn:li:dataset:b", "ownership", "{\"owners\":[]}");
    RetiredTombstoneRun run = run(false);
    RelationshipReferencePlace place = place(true);

    List<Referrer> referrers =
        place.resolve(
            run,
            List.of(
                ref("urn:li:dataset:a", "ownership"),
                ref("urn:li:dataset:a", "ownership"),
                ref("urn:li:dataset:b", "ownership"),
                ref("urn:li:dataset:missing", "ownership")));

    assertEquals(referrers.size(), 1);
    Referrer referrer = referrers.get(0);
    assertEquals(referrer.removal(), Removal.EDIT);
    assertEquals(referrer.fields(), List.of("ownership.owners.owner"));
    assertEquals(referrer.paths(), List.of("/owners/*/owner"));
    Ownership stored = new Ownership(RecordUtils.toDataMap(OWNERSHIP));
    assertTrue(place.edit(run, referrer).apply(stored));
    assertEquals(stored.getOwners().size(), 1);
    assertEquals(stored.getOwners().get(0).getOwner().toString(), "urn:li:corpuser:kept");
  }

  @Test
  public void testARequiredFieldIsDeletedWithItsAspectOnlyWithCascade() {
    row("urn:li:chart:a", "container", "{\"container\":\"urn:li:oldThing:x\"}")
        .setSystemMetadata("{\"version\":\"5\"}");
    List<AspectRef> candidates = List.of(ref("urn:li:chart:a", "container"));

    Referrer cascading = place(true).resolve(run(true), candidates).get(0);
    Referrer stopping = place(true).resolve(run(false), candidates).get(0);

    assertEquals(cascading.removal(), Removal.DELETE_ASPECT);
    // The delete is bounded by the version the decision was made on.
    assertEquals(cascading.version(), Long.valueOf(5L));
    assertEquals(stopping.removal(), Removal.LEAVE);
    assertTrue(stopping.reason().contains("required"));
  }

  @Test
  public void testAKeyIsReadFromTheUrnAndDeletedWithItsEntityOnlyWithCascade() {
    AspectRef featureTable =
        ref("urn:li:mlFeatureTable:(urn:li:oldThing:x,t1)", "mlFeatureTableKey");
    AspectRef other = ref("urn:li:mlFeatureTable:(urn:li:dataPlatform:y,t2)", "mlFeatureTableKey");

    List<Referrer> referrers = place(true).resolve(run(true), List.of(featureTable, other));

    assertEquals(referrers.size(), 1);
    assertEquals(referrers.get(0).aspect(), featureTable);
    assertEquals(referrers.get(0).removal(), Removal.DELETE_ENTITY);
    assertEquals(
        place(true).resolve(run(false), List.of(featureTable)).get(0).removal(), Removal.LEAVE);
    // The key isn't read from the store.
    verify(aspectDao, never()).batchGet(any(), anySet(), eq(false));
  }

  @Test
  public void testAWideningFieldOrAnUnreadableAspectIsLeft() {
    row("urn:li:glossaryTerm:t", "glossaryTermInfo", "{\"parentNode\":\"urn:li:oldThing:x\"}");
    row("urn:li:dataset:broken", "ownership", "not json");

    List<Referrer> referrers =
        place(true)
            .resolve(
                run(true),
                List.of(
                    ref("urn:li:glossaryTerm:t", "glossaryTermInfo"),
                    ref("urn:li:dataset:broken", "ownership")));

    assertEquals(referrers.size(), 2);
    assertEquals(referrers.get(0).removal(), Removal.LEAVE);
    assertTrue(referrers.get(0).reason().contains("catalog rule"));
    assertEquals(referrers.get(1).removal(), Removal.LEAVE);
    assertTrue(referrers.get(1).reason().startsWith("couldn't read the aspect"));
  }

  @Test
  public void testAReferrerTheRegistryDoesNotKnowIsLeft() {
    row("urn:li:dataset:a", "noSuchAspect", "{}");
    row("urn:li:noSuchThing:b", "ownership", "{}");

    List<Referrer> referrers =
        place(true)
            .resolve(
                run(true),
                List.of(
                    ref("urn:li:dataset:a", "noSuchAspect"),
                    ref("urn:li:noSuchThing:b", "ownership")));

    assertEquals(referrers.size(), 2);
    for (Referrer referrer : referrers) {
      assertEquals(referrer.removal(), Removal.LEAVE);
      assertTrue(referrer.reason().endsWith("isn't in this version's entity registry"));
    }
    assertTrue(referrers.get(1).reason().startsWith("noSuchThing.ownership"));
  }

  @Test
  public void testTheStrictestFieldOfAnAspectDecides() {
    // An aspect with a urn in a list and in a required field goes whole under cascade.
    AspectRef candidate = ref("urn:li:dataset:a", "x");
    List<RelationshipFields.Field> fields =
        List.of(
            new RelationshipFields.Field(
                "R", "x", "/list/*", "x.list", RelationshipFields.Shape.LIST, false),
            new RelationshipFields.Field(
                "R", "x", "/one", "x.one", RelationshipFields.Shape.REQUIRED, false));
    Ownership stored =
        new Ownership(
            RecordUtils.toDataMap(
                "{\"list\":[\"urn:li:oldThing:a\"],\"one\":\"urn:li:oldThing:b\"}"));

    Referrer referrer =
        RelationshipReferencePlace.decide(candidate, stored, 2L, fields, "oldThing", true);

    assertEquals(referrer.removal(), Removal.DELETE_ASPECT);
    assertEquals(referrer.fields(), List.of("x.list", "x.one"));
  }

  private RelationshipReferencePlace place(boolean canRead) {
    when(index.canRead()).thenReturn(canRead);
    return new RelationshipReferencePlace(index, FIELDS, aspectDao);
  }

  private EntityAspect row(String urn, String aspect, String metadata) {
    EntityAspect row = new EntityAspect();
    row.setUrn(urn);
    row.setAspect(aspect);
    row.setMetadata(metadata);
    rows.put(new EntityAspectIdentifier(urn, aspect, 0), row);
    return row;
  }

  private static AspectRef ref(String urn, String aspect) {
    return new AspectRef(UrnUtils.getUrn(urn), aspect);
  }
}
