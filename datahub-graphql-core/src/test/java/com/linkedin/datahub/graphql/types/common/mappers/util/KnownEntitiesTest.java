package com.linkedin.datahub.graphql.types.common.mappers.util;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.TestUtils;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import java.util.List;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class KnownEntitiesTest {

  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)");
  private static final Urn FROM_NEWER_BUILD = UrnUtils.getUrn("urn:li:entityFromNewerBuild:x");

  private final QueryContext context = TestUtils.getMockAllowContext();

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testMapAllKeepsOrderAndDropsUnrepresentable() {
    List<Entity> entities =
        KnownEntities.mapAll(context, List.of(FROM_NEWER_BUILD, DATASET, FROM_NEWER_BUILD));

    assertEquals(entities.size(), 1);
    assertEquals(entities.get(0).getUrn(), DATASET.toString());
  }

  @Test
  public void testMapFirst() {
    assertEquals(
        KnownEntities.mapFirst(context, List.of(FROM_NEWER_BUILD, DATASET)).getUrn(),
        DATASET.toString());
    assertNull(KnownEntities.mapFirst(context, List.of(FROM_NEWER_BUILD)));
    // A known outer type whose key references an unknown type is passed over too.
    Urn nested = UrnUtils.getUrn("urn:li:schemaField:(" + FROM_NEWER_BUILD + ",col)");
    assertEquals(
        KnownEntities.mapFirst(context, List.of(nested, DATASET)).getUrn(), DATASET.toString());
  }

  @Test
  public void testIsKnownLooksInsideKeys() {
    assertTrue(KnownEntities.isKnown(context, DATASET));
    assertFalse(KnownEntities.isKnown(context, FROM_NEWER_BUILD));
    assertFalse(
        KnownEntities.isKnown(
            context, UrnUtils.getUrn("urn:li:monitor:(urn:li:entityFromNewerBuild:x,m)")));
    // Without a registry nothing can be judged, so everything counts as known.
    assertTrue(KnownEntities.isKnown(null, FROM_NEWER_BUILD));
  }

  @Test
  public void testStrictMapsEveryUrnAsBefore() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);

    assertTrue(KnownEntities.isKnown(context, FROM_NEWER_BUILD));
    List<Entity> entities = KnownEntities.mapAll(context, List.of(FROM_NEWER_BUILD, DATASET));
    assertEquals(entities.size(), 2);
    assertNull(entities.get(0));
    assertEquals(entities.get(1).getUrn(), DATASET.toString());
    assertNull(KnownEntities.mapFirst(context, List.of(FROM_NEWER_BUILD, DATASET)));
    assertThrows(IndexOutOfBoundsException.class, () -> KnownEntities.mapFirst(context, List.of()));
  }

  @Test
  public void testSchemaFieldNeedsAParentGraphQLCanRepresent() {
    // The loader returns a schema field whose parent GraphQL can't represent (telemetry is in the
    // registry but not modelled) as missing, so it is left out wherever it would be required.
    Urn onTelemetry = UrnUtils.getUrn("urn:li:schemaField:(urn:li:telemetry:client,col_b)");
    Urn onDataset = UrnUtils.getUrn("urn:li:schemaField:(" + DATASET + ",col_a)");

    assertEquals(
        KnownEntities.mapAll(context, List.of(onTelemetry, onDataset)).stream()
            .map(Entity::getUrn)
            .toList(),
        List.of(onDataset.toString()));
    assertEquals(
        KnownEntities.mapFirst(context, List.of(onTelemetry, onDataset)).getUrn(),
        onDataset.toString());
    assertFalse(KnownEntities.isRepresentable(context, onTelemetry));
    assertFalse(KnownEntities.hasRepresentableParent(context, onTelemetry));
    assertTrue(KnownEntities.hasRepresentableParent(context, onDataset));
    assertTrue(KnownEntities.hasRepresentableParent(context, DATASET));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiredEntityTypesAreLeftOutWhateverTheFlags(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    QueryContext retiring =
        TestUtils.getMockAllowContextWithRetiredNames(RetiredNamesForTests.TOMBSTONE);
    Urn retired = UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN);
    Urn nestsRetired =
        UrnUtils.getUrn("urn:li:schemaField:(" + RetiredNamesForTests.RETIRED_ENTITY_URN + ",col)");

    assertEquals(
        urns(KnownEntities.mapAll(retiring, List.of(retired, DATASET, nestsRetired))),
        List.of(DATASET.toString()));
    assertEquals(
        KnownEntities.mapFirst(retiring, List.of(retired, DATASET)).getUrn(), DATASET.toString());
    assertNull(KnownEntities.mapFirst(retiring, List.of(retired)));
    // A read may have stripped every reference to a retired type.
    assertNull(KnownEntities.mapFirst(retiring, List.of()));
    assertFalse(KnownEntities.isKnown(retiring, retired));
    assertFalse(KnownEntities.isKnown(retiring, nestsRetired));
    assertFalse(KnownEntities.isReturnable(retiring, retired));
    assertFalse(KnownEntities.hasRepresentableParent(retiring, nestsRetired));
    assertTrue(KnownEntities.isReturnable(retiring, DATASET));
    assertTrue(KnownEntities.toleratesUnknown(retiring, retired));
    assertTrue(KnownEntities.mayOmitReferences(retiring));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testUrnsThatAreNotRetiredAreMappedAsWithNothingRetired(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    QueryContext retiring =
        TestUtils.getMockAllowContextWithRetiredNames(RetiredNamesForTests.TOMBSTONE);
    List<Urn> mixed = List.of(FROM_NEWER_BUILD, DATASET, FROM_NEWER_BUILD);

    assertEquals(
        urns(KnownEntities.mapAll(retiring, mixed)), urns(KnownEntities.mapAll(context, mixed)));
    assertEquals(
        KnownEntities.isKnown(retiring, FROM_NEWER_BUILD),
        KnownEntities.isKnown(context, FROM_NEWER_BUILD));
    assertEquals(
        KnownEntities.isReturnable(retiring, FROM_NEWER_BUILD),
        KnownEntities.isReturnable(context, FROM_NEWER_BUILD));
    assertEquals(
        KnownEntities.toleratesUnknown(retiring, FROM_NEWER_BUILD),
        mode.toleratesUnknownEntityAspect());
    // Nothing retired: references are left out only while unknown data is tolerated.
    assertEquals(KnownEntities.mayOmitReferences(context), mode.toleratesUnknownEntityAspect());
  }

  @Test
  public void testStrictOmissionIsDecidedPerReference() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    QueryContext retiring =
        TestUtils.getMockAllowContextWithRetiredNames(RetiredNamesForTests.TOMBSTONE);
    Urn retired = UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN);
    Urn nestsRetired =
        UrnUtils.getUrn("urn:li:schemaField:(" + RetiredNamesForTests.RETIRED_ENTITY_URN + ",col)");

    assertTrue(KnownEntities.isOmitted(retiring, retired));
    assertTrue(KnownEntities.isOmitted(retiring, nestsRetired));
    assertFalse(KnownEntities.isOmitted(retiring, FROM_NEWER_BUILD));
    assertFalse(KnownEntities.isOmitted(retiring, DATASET));

    assertTrue(KnownEntities.mayHaveOmittedAll(retiring, List.of(retired)));
    // Reads strip references to retired types, which can leave none.
    assertTrue(KnownEntities.mayHaveOmittedAll(retiring, List.of()));
    assertFalse(KnownEntities.mayHaveOmittedAll(retiring, List.of(FROM_NEWER_BUILD)));
    assertFalse(KnownEntities.mayHaveOmittedAll(retiring, List.of(retired, FROM_NEWER_BUILD)));
    // Nothing retired: strict handling keeps everything.
    assertFalse(KnownEntities.mayHaveOmittedAll(context, List.of()));
  }

  /** The urns of the mapped entities, null for an urn mapped to null. */
  private static List<String> urns(List<Entity> entities) {
    return entities.stream().map(entity -> entity == null ? null : entity.getUrn()).toList();
  }
}
