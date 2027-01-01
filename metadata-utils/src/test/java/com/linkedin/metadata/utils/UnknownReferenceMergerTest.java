package com.linkedin.metadata.utils;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.incident.IncidentAssignee;
import com.linkedin.incident.IncidentAssigneeArray;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.incident.IncidentSource;
import com.linkedin.incident.IncidentSourceType;
import com.linkedin.incident.IncidentState;
import com.linkedin.incident.IncidentStatus;
import com.linkedin.incident.IncidentType;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A write keeps the stored references to entity types only a newer version knows, which reads drop,
 * and rejects ones it adds.
 */
public class UnknownReferenceMergerTest {

  private static final Predicate<String> ANY_UNKNOWN_TYPE = entityType -> true;

  private static final Urn ALICE = UrnUtils.getUrn("urn:li:corpuser:alice");
  private static final Urn CAROL = UrnUtils.getUrn("urn:li:corpuser:carol");
  private static final Urn BOT = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");
  private static final Urn OTHER_BOT = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot2");

  /** An entity type whose stored references a write may remove, as the retired ones. */
  private static final Predicate<String> RETIRED_TYPE = "retiredThing"::equals;

  private static final Urn RETIRED = UrnUtils.getUrn("urn:li:retiredThing:old1");

  private final EntityRegistry registry = registry();

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testWritingBackWhatWasReadKeepsTheStoredAspect() {
    final Ownership stored = ownership(ALICE, BOT);
    final Ownership request = ownership(ALICE);

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            stored,
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(result.preserved(), 1);
    assertEquals(request, stored);
  }

  @Test
  public void testKeptReferencesStayAtTheirStoredPosition() {
    final Ownership request = ownership(ALICE, CAROL);

    UnknownReferenceMerger.merge(
        request,
        ownership(ALICE, BOT),
        registry,
        ANY_UNKNOWN_TYPE,
        UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(owners(request), List.of(ALICE, BOT, CAROL));
  }

  @Test
  public void testClearingTheListKeepsWhatTheClientCouldNotSee() {
    final Ownership request = ownership();

    UnknownReferenceMerger.merge(
        request,
        ownership(ALICE, BOT),
        registry,
        ANY_UNKNOWN_TYPE,
        UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(owners(request), List.of(BOT));
  }

  @Test
  public void testClearedRecordTheClientSawStaysCleared() {
    // Readers saw the source without its unknown urn, so clearing it was deliberate.
    final IncidentInfo request = incident();

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            incident().setSource(source(BOT)),
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(result.preserved(), 0);
    assertFalse(request.hasSource());
  }

  @Test
  public void testUnknownUrnOfARecordTheClientKeptIsKept() {
    final IncidentInfo request = incident().setSource(source(null));

    UnknownReferenceMerger.merge(
        request,
        incident().setSource(source(BOT)),
        registry,
        ANY_UNKNOWN_TYPE,
        UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(request.getSource().getSourceUrn(), BOT);
  }

  @Test
  public void testClearedRecordTheClientCouldNotSeeIsKept() {
    // An attribution whose required actor is of an unknown type is dropped whole on read.
    final Ownership stored = ownership(ALICE);
    stored.getOwners().get(0).setAttribution(new MetadataAttribution().setTime(0L).setActor(BOT));
    final Ownership request = ownership(ALICE);

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            stored,
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(result.preserved(), 1);
    assertEquals(request, stored);
  }

  @Test
  public void testEditedElementKeepsTheUnknownUrnsTheClientCouldNotSee() {
    final Ownership stored = ownership(ALICE);
    stored.getOwners().get(0).setAttribution(new MetadataAttribution().setTime(0L).setActor(BOT));
    final Ownership request = ownership(ALICE);
    request.getOwners().get(0).setType(OwnershipType.TECHNICAL_OWNER);

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            stored,
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(result.preserved(), 1);
    final Owner owner = request.getOwners().get(0);
    assertEquals(owner.getType(), OwnershipType.TECHNICAL_OWNER);
    assertEquals(owner.getAttribution().getActor(), BOT);
  }

  @Test
  public void testEditedElementIsNotMatchedWhenAnotherStoredElementHoldsTheSameUrns() {
    // Two stored owners hold only alice, so the edited one can't be told apart.
    final Ownership stored = ownership(ALICE, ALICE);
    stored.getOwners().get(0).setAttribution(new MetadataAttribution().setTime(0L).setActor(BOT));
    stored.getOwners().get(1).setType(OwnershipType.TECHNICAL_OWNER);
    final Ownership request = ownership(ALICE, ALICE);
    request.getOwners().get(0).setType(OwnershipType.BUSINESS_OWNER);
    request.getOwners().get(1).setType(OwnershipType.TECHNICAL_OWNER);

    UnknownReferenceMerger.merge(
        request,
        stored,
        registry,
        ANY_UNKNOWN_TYPE,
        UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertFalse(request.getOwners().get(0).hasAttribution());
    assertFalse(request.getOwners().get(1).hasAttribution());
  }

  @Test
  public void testClearedListOfElementsTheClientSawStaysAbsent() {
    final IncidentInfo request = incident();

    UnknownReferenceMerger.merge(
        request,
        incident().setAssignees(assignees(assignee(ALICE, BOT))),
        registry,
        ANY_UNKNOWN_TYPE,
        UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertFalse(request.hasAssignees());
  }

  @Test
  public void testClearedListKeepsOnlyElementsTheClientCouldNotSee() {
    final IncidentInfo request = incident();

    UnknownReferenceMerger.merge(
        request,
        incident().setAssignees(assignees(assignee(ALICE, BOT), assignee(BOT, null))),
        registry,
        ANY_UNKNOWN_TYPE,
        UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(request.getAssignees(), assignees(assignee(BOT, null)));
  }

  @Test
  public void testAddedReferenceIsReportedAndNothingIsMerged() {
    final Ownership request = ownership(ALICE, OTHER_BOT);

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            ownership(ALICE, BOT),
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(result.added(), Set.of(OTHER_BOT.toString()));
    assertEquals(owners(request), List.of(ALICE, OTHER_BOT));
  }

  @Test
  public void testStoredReferenceSentBackIsNotAnAddition() {
    final Ownership request = ownership(BOT, ALICE);

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            ownership(ALICE, BOT),
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertTrue(result.added().isEmpty());
    assertEquals(owners(request), List.of(BOT, ALICE));
  }

  @Test
  public void testHiddenElementAlreadyInTheRequestIsNotAddedAgain() {
    // A patch is applied to the stored row, so the request already holds the hidden owner, but
    // rebuilt: a number parsed from the stored JSON as an Integer can be a Long there. It's the
    // same element and must be kept once.
    final Ownership stored = ownership(ALICE);
    stored.getOwners().add(attributedOwner(BOT));
    stored.getOwners().get(1).getAttribution().data().put("time", 0);
    final Ownership request = ownership(ALICE);
    request.getOwners().add(attributedOwner(BOT));
    request.getOwners().add(new Owner().setOwner(CAROL).setType(OwnershipType.DATAOWNER));

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            stored,
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(owners(request), List.of(ALICE, BOT, CAROL));
    assertEquals(result.preserved(), 0);
  }

  @Test
  public void testHiddenElementThatDiffersByValueIsStillPutBack() {
    // Equal numbers of different Java types are the same value; different values are not.
    final Ownership stored = ownership(ALICE);
    stored.getOwners().add(attributedOwner(BOT));
    final Ownership request = ownership(ALICE);
    final Owner edited = attributedOwner(BOT);
    edited.getAttribution().setTime(1L);
    request.getOwners().add(edited);

    UnknownReferenceMerger.merge(
        request,
        stored,
        registry,
        ANY_UNKNOWN_TYPE,
        UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(owners(request), List.of(ALICE, BOT, BOT));
  }

  @Test
  public void testValueComparisonHandlesEveryNumberKind() {
    // Integer/Long and Float/Double holding the same value match; NaN matches NaN; others differ.
    assertTrue(UnknownReferenceMerger.sameValue(0, 0L));
    assertTrue(UnknownReferenceMerger.sameValue(0.1f, 0.1d));
    assertTrue(UnknownReferenceMerger.sameValue(Double.NaN, Float.NaN));
    assertFalse(UnknownReferenceMerger.sameValue(1, 2L));
    assertFalse(UnknownReferenceMerger.sameValue(1, "1"));
  }

  @Test
  public void testValuesComparedEqualHashEqual() {
    // Each row holds values sameValue treats as equal, in different Java types or key orders.
    final Object[][] equal = {
      {0, 0L, 0.0d, -0.0d, 0.00f},
      {1, 1L, 1.0d, 1.0f},
      {0.1f, 0.1d},
      {1.5d, 1.50f},
      {Double.NaN, Float.NaN},
      {
        new DataMap(java.util.Map.of("a", 1, "b", "x")),
        new DataMap(java.util.Map.of("b", "x", "a", 1L))
      },
      {
        new DataList(List.of(1, new DataList(List.of(2.0d)))),
        new DataList(List.of(1L, new DataList(List.of(2))))
      },
    };
    for (Object[] row : equal) {
      for (Object value : row) {
        assertTrue(UnknownReferenceMerger.sameValue(row[0], value), row[0] + " vs " + value);
        assertEquals(
            UnknownReferenceMerger.sameValueHash(value),
            UnknownReferenceMerger.sameValueHash(row[0]),
            row[0] + " vs " + value);
      }
    }
  }

  @Test
  public void testWithoutAStoredAspectEveryUnknownReferenceIsAnAddition() {
    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            ownership(ALICE, BOT),
            null,
            registry,
            ANY_UNKNOWN_TYPE,
            UnknownReferenceMerger.NO_REMOVABLE_ENTITY_TYPE);

    assertEquals(result.added(), Set.of(BOT.toString()));
  }

  @Test
  public void testAStoredReferenceOfARemovableTypeTheRequestDroppedIsNotPutBack() {
    // Built from the aspect as stored, then edited: only the retired owner is gone.
    final Ownership request = ownership(ALICE, BOT);

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request, ownership(ALICE, RETIRED, BOT), registry, ANY_UNKNOWN_TYPE, RETIRED_TYPE);

    assertEquals(result.preserved(), 0);
    assertEquals(result.added(), Set.of());
    assertEquals(owners(request), List.of(ALICE, BOT));
  }

  @Test
  public void testOtherUnknownReferencesTheRequestDroppedAreStillPutBack() {
    final Ownership request = ownership(ALICE);

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request, ownership(ALICE, RETIRED, BOT), registry, ANY_UNKNOWN_TYPE, RETIRED_TYPE);

    assertEquals(result.preserved(), 1);
    assertEquals(owners(request), List.of(ALICE, BOT));
  }

  @Test
  public void testAddingAReferenceOfARemovableTypeIsStillAnAddition() {
    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            ownership(ALICE, RETIRED), ownership(ALICE), registry, ANY_UNKNOWN_TYPE, RETIRED_TYPE);

    assertEquals(result.added(), Set.of(RETIRED.toString()));
  }

  @Test
  public void testAHiddenElementHeldWithoutItsRemovableReferenceIsNotPutBackTwice() {
    // Readers never see an assignee only a newer version knows. The request was built from the
    // aspect as stored, and the edit removed only that assignee's retired impersonator.
    final IncidentInfo request =
        incident().setAssignees(assignees(assignee(ALICE, null), assignee(BOT, null)));

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            incident().setAssignees(assignees(assignee(ALICE, null), assignee(BOT, RETIRED))),
            registry,
            ANY_UNKNOWN_TYPE,
            RETIRED_TYPE);

    assertEquals(result.preserved(), 0);
    assertEquals(request.getAssignees(), assignees(assignee(ALICE, null), assignee(BOT, null)));
  }

  @Test
  public void testAHiddenElementTheRequestDroppedWholeIsPutBackAsStored() {
    // The assignee also references a type only a newer version knows, which must not be lost, so
    // dropping the whole element doesn't remove its retired reference either.
    final IncidentInfo request = incident().setAssignees(assignees(assignee(ALICE, null)));

    final UnknownReferenceMerger.MergeResult result =
        UnknownReferenceMerger.merge(
            request,
            incident().setAssignees(assignees(assignee(ALICE, null), assignee(BOT, RETIRED))),
            registry,
            ANY_UNKNOWN_TYPE,
            RETIRED_TYPE);

    assertEquals(result.preserved(), 1);
    assertEquals(request.getAssignees(), assignees(assignee(ALICE, null), assignee(BOT, RETIRED)));
  }

  @Test
  public void testStrictHandlingMergesNothingAndNeverReadsTheStoredAspect() {
    // Reading the stored aspect parses the stored row; with tolerance off that cost isn't paid.
    final Ownership request = ownership(ALICE, OTHER_BOT);

    final UnknownReferenceMerger.MergeResult result =
        StrictHandling.INSTANCE.mergeStoredReferences(
            request,
            () -> {
              throw new AssertionError("stored aspect read with tolerance off");
            },
            registry,
            false);

    assertEquals(result, UnknownReferenceMerger.MergeResult.NONE);
    assertEquals(owners(request), List.of(ALICE, OTHER_BOT));
  }

  @Test
  public void testTolerantHandlingReadsTheStoredAspectOnce() {
    final Ownership request = ownership(ALICE);
    final AtomicInteger reads = new AtomicInteger();

    final UnknownReferenceMerger.MergeResult result =
        TolerantHandling.INSTANCE.mergeStoredReferences(
            request,
            () -> {
              reads.incrementAndGet();
              return ownership(ALICE, BOT);
            },
            registry,
            false);

    assertEquals(reads.get(), 1);
    assertEquals(result.preserved(), 1);
    assertEquals(owners(request), List.of(ALICE, BOT));
  }

  private static Ownership ownership(final Urn... owners) {
    final OwnerArray ownerArray = new OwnerArray();
    for (Urn owner : owners) {
      ownerArray.add(new Owner().setOwner(owner).setType(OwnershipType.DATAOWNER));
    }
    return new Ownership()
        .setOwners(ownerArray)
        .setLastModified(new AuditStamp().setTime(0L).setActor(ALICE));
  }

  private static Owner attributedOwner(final Urn owner) {
    return new Owner()
        .setOwner(owner)
        .setType(OwnershipType.DATAOWNER)
        .setAttribution(new MetadataAttribution().setTime(0L).setActor(ALICE));
  }

  private static IncidentInfo incident() {
    return new IncidentInfo()
        .setType(IncidentType.OPERATIONAL)
        .setEntities(new UrnArray(List.of(ALICE)))
        .setStatus(
            new IncidentStatus()
                .setState(IncidentState.ACTIVE)
                .setLastUpdated(new AuditStamp().setTime(0L).setActor(ALICE)))
        .setCreated(new AuditStamp().setTime(0L).setActor(ALICE));
  }

  private static IncidentSource source(final Urn sourceUrn) {
    final IncidentSource source = new IncidentSource().setType(IncidentSourceType.MANUAL);
    if (sourceUrn != null) {
      source.setSourceUrn(sourceUrn);
    }
    return source;
  }

  private static IncidentAssignee assignee(final Urn actor, final Urn impersonator) {
    final AuditStamp assignedAt = new AuditStamp().setTime(0L).setActor(ALICE);
    if (impersonator != null) {
      assignedAt.setImpersonator(impersonator);
    }
    return new IncidentAssignee().setActor(actor).setAssignedAt(assignedAt);
  }

  private static IncidentAssigneeArray assignees(final IncidentAssignee... assignees) {
    return new IncidentAssigneeArray(List.of(assignees));
  }

  private static List<Urn> owners(final Ownership ownership) {
    return ownership.getOwners().stream().map(Owner::getOwner).toList();
  }

  private static EntityRegistry registry() {
    final EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec(anyString())).thenReturn(Optional.empty());
    when(registry.findEntitySpec("corpuser")).thenReturn(Optional.of(mock(EntitySpec.class)));
    return registry;
  }
}
