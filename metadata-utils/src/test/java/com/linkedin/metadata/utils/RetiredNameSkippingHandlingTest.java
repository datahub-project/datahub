package com.linkedin.metadata.utils;

import static com.linkedin.metadata.utils.RetiredNamesForTests.CHART_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ASPECT;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ASPECT_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.metadata.key.ChartKey;
import com.linkedin.metadata.key.CorpUserKey;
import com.linkedin.metadata.key.DatasetKey;
import com.linkedin.metadata.key.SchemaFieldKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RetiredNameSkippingHandlingTest {

  private static final Urn RETIRED_ENTITY = UrnUtils.getUrn(RETIRED_ENTITY_URN);
  private static final Urn DATASET = UrnUtils.getUrn(DATASET_URN);
  private static final Urn CHART = UrnUtils.getUrn(CHART_URN);
  private static final String NEWER_TYPE = "entityFromNewerBuild";
  private static final String NEWER_URN = "urn:li:entityFromNewerBuild:x";
  private static final String ALICE = "urn:li:corpuser:alice";

  private EntityRegistry registry;
  private MetricUtils metricUtils;
  private Optional<MetricUtils> metrics;
  private Logger log;
  private AtomicLong clock;
  private UnknownDataGuard site;

  @BeforeMethod
  public void setUp() {
    UnknownDataGuard.resetLogWindows();
    EntitySpec dataset = withKey(mock(EntitySpec.class), new DatasetKey().schema());
    when(dataset.getAspectSpec("status")).thenReturn(mock(AspectSpec.class));
    EntitySpec chart = withKey(mock(EntitySpec.class), new ChartKey().schema());
    when(chart.getAspectSpec(RETIRED_ASPECT)).thenReturn(mock(AspectSpec.class));
    EntitySpec corpUser = withKey(mock(EntitySpec.class), new CorpUserKey().schema());
    EntitySpec schemaField = withKey(mock(EntitySpec.class), new SchemaFieldKey().schema());
    registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec(anyString())).thenReturn(Optional.empty());
    when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(dataset));
    when(registry.findEntitySpec("chart")).thenReturn(Optional.of(chart));
    when(registry.findEntitySpec("corpuser")).thenReturn(Optional.of(corpUser));
    when(registry.findEntitySpec("schemaField")).thenReturn(Optional.of(schemaField));
    when(registry.getEntitySpec("dataset")).thenReturn(dataset);
    when(registry.getEntitySpec("chart")).thenReturn(chart);
    when(registry.findAspectSpec(anyString(), anyString())).thenCallRealMethod();
    when(registry.getRetiredNames()).thenReturn(RetiredNamesForTests.TOMBSTONE);
    metricUtils = mock(MetricUtils.class);
    metrics = Optional.of(metricUtils);
    log = mock(Logger.class);
    clock = new AtomicLong(1_000L);
    site = UnknownDataGuard.forSite(RetiredNameSkippingHandlingTest.class, "MCL", log, clock::get);
  }

  @AfterMethod(alwaysRun = true)
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiredEntityTypeIsSkippedWhateverTheFlags(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    assertFalse(
        handling.admit(site, registry, metrics, RETIRED_ENTITY_TYPE, null, RETIRED_ENTITY_URN));
    assertFalse(handling.admitUrn(site, registry, metrics, RETIRED_ENTITY_URN, "status"));
    assertFalse(
        handling.admitEvent(
            site, registry, metrics, RETIRED_ENTITY, RETIRED_ENTITY_TYPE, "status"));
    // An event is checked by its urn and by its entity type, as a write is.
    assertFalse(handling.admitEvent(site, registry, metrics, RETIRED_ENTITY, "dataset", "status"));
    assertFalse(
        handling.admitEvent(site, registry, metrics, DATASET, RETIRED_ENTITY_TYPE, "status"));

    verifyCountedAsRetired(5);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiredAspectIsSkippedOnlyOnTheEntityTypeItWasRetiredFrom(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    assertFalse(
        handling.admit(
            site, registry, metrics, RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT, DATASET_URN));
    assertFalse(handling.admitUrn(site, registry, metrics, DATASET_URN, RETIRED_ASPECT));
    assertFalse(
        handling.admitEvent(
            site, registry, metrics, DATASET, RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT));

    assertTrue(handling.admit(site, registry, metrics, "chart", RETIRED_ASPECT, CHART_URN));
    assertTrue(handling.admitUrn(site, registry, metrics, CHART_URN, RETIRED_ASPECT));
    assertTrue(handling.admitEvent(site, registry, metrics, CHART, "chart", RETIRED_ASPECT));

    verifyCountedAsRetired(3);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testUrnWhoseKeyHoldsARetiredEntityTypeIsSkippedWhateverTheFlags(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    UnknownDataHandling handling = UnknownDataHandlings.handling();
    String retiredField = "urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col)";
    String chartField = "urn:li:schemaField:(" + CHART_URN + ",col)";

    assertFalse(handling.admitUrn(site, registry, metrics, retiredField, null));
    assertFalse(
        handling.admitEvent(
            site,
            registry,
            metrics,
            UrnUtils.getUrn(retiredField),
            "schemaField",
            "documentation"));
    assertTrue(handling.admitUrn(site, registry, metrics, chartField, null));
    assertTrue(
        handling.admitEvent(
            site, registry, metrics, UrnUtils.getUrn(chartField), "schemaField", null));
    // A rollback leaves its rows in place, and counts them as such.
    assertTrue(handling.isUnknownUrn(registry, retiredField, null));
    assertFalse(handling.isUnknownUrn(registry, chartField, null));

    verifyCountedAsRetired(2);
  }

  @Test
  public void testRegistryWithoutAListRetiresNothing() {
    UnknownDataHandling wrapped = mock(UnknownDataHandling.class);
    when(wrapped.admit(any(), any(), any(), any(), any(), any())).thenReturn(true);
    UnknownDataHandlingsForTests.use(wrapped);
    // A mocked registry returns null from getRetiredNames().
    when(registry.getRetiredNames()).thenReturn(null);

    assertTrue(
        UnknownDataHandlings.handling()
            .admit(site, registry, metrics, RETIRED_ENTITY_TYPE, null, RETIRED_ENTITY_URN));
    verifyNoInteractions(metricUtils);
  }

  @Test
  public void testOnlyNamesThatAreNotRetiredReachTheWrappedHandling() {
    UnknownDataHandling wrapped = mock(UnknownDataHandling.class);
    when(wrapped.admit(any(), any(), any(), any(), any(), any())).thenReturn(false);
    when(wrapped.admitUrn(any(), any(), any(), any(), any())).thenReturn(false);
    when(wrapped.admitEvent(any(), any(), any(), any(), any(), any())).thenReturn(false);
    when(wrapped.toleratesUnknownEntityAspect()).thenReturn(true);
    UnknownDataHandlingsForTests.use(wrapped);
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    handling.admit(site, registry, metrics, RETIRED_ENTITY_TYPE, null, RETIRED_ENTITY_URN);
    handling.admitUrn(site, registry, metrics, DATASET_URN, RETIRED_ASPECT);
    handling.admitEvent(site, registry, metrics, RETIRED_ENTITY, RETIRED_ENTITY_TYPE, null);
    verifyNoInteractions(wrapped);

    // The wrapped handling decides the rest, and still reports the flags.
    assertFalse(handling.admit(site, registry, metrics, "dataset", "status", DATASET_URN));
    assertFalse(handling.admitUrn(site, registry, metrics, DATASET_URN, "status"));
    assertFalse(handling.admitEvent(site, registry, metrics, DATASET, "dataset", "status"));
    assertTrue(handling.toleratesUnknownEntityAspect());
    verify(wrapped).admit(site, registry, metrics, "dataset", "status", DATASET_URN);
    verify(wrapped).admitUrn(site, registry, metrics, DATASET_URN, "status");
    verify(wrapped).admitEvent(site, registry, metrics, DATASET, "dataset", "status");
    verify(metricUtils, times(3)).increment(any(Class.class), anyString(), anyDouble());
  }

  @Test
  public void testSkipsAreLoggedOncePerSiteAndNamePerMinute() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    UnknownDataHandling handling = UnknownDataHandlings.handling();
    UnknownDataGuard otherSite =
        UnknownDataGuard.forSite(RetiredNameSkippingHandlingTest.class, "CDC row", log, clock::get);

    for (int i = 0; i < 3; i++) {
      handling.admit(site, registry, Optional.empty(), RETIRED_ENTITY_TYPE, null, i);
      handling.admit(
          site, registry, Optional.empty(), RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT, i);
      handling.admit(otherSite, registry, Optional.empty(), RETIRED_ENTITY_TYPE, null, i);
    }
    // Two names at one site and one at the other, each logged once, saying the name was retired.
    verify(log, times(3))
        .warn(anyString(), any(), any(), argThat(reason -> reason.toString().contains("retired")));

    clock.addAndGet(TimeUnit.MINUTES.toNanos(1));
    handling.admit(site, registry, Optional.empty(), RETIRED_ENTITY_TYPE, null, 3);

    // The next report carries the skips suppressed since the last one.
    verify(log).warn(anyString(), eq("MCL"), eq("3"), any(), eq(2L));
    verifyNoMoreInteractions(log);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiredNamesAreToleratedWhateverTheFlags(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    assertTrue(handling.toleratesUnknown(registry, RETIRED_ENTITY_TYPE, null));
    assertTrue(handling.toleratesUnknown(registry, RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT));
    // Every other name gets the flags' answer.
    assertEquals(
        handling.toleratesUnknown(registry, "chart", RETIRED_ASPECT),
        mode.toleratesUnknownEntityAspect());
    assertEquals(
        handling.toleratesUnknown(registry, NEWER_TYPE, null), mode.toleratesUnknownEntityAspect());
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiredNamesReadAsUnknownWhateverTheFlags(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    assertTrue(handling.isUnknown(registry, RETIRED_ENTITY_TYPE, null));
    assertTrue(handling.isUnknown(registry, RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT));
    assertFalse(handling.isUnknown(registry, "chart", RETIRED_ASPECT));
    assertTrue(handling.isUnknownUrn(registry, RETIRED_ENTITY_URN, null));
    assertTrue(handling.isUnknownUrn(registry, DATASET_URN, RETIRED_ASPECT));
    assertFalse(handling.isUnknownUrn(registry, CHART_URN, RETIRED_ASPECT));
    assertTrue(handling.entitySpecForData(registry, RETIRED_ENTITY_TYPE).isEmpty());
    assertTrue(
        handling.aspectSpecForData(registry, RETIRED_ASPECT_ENTITY_TYPE, RETIRED_ASPECT).isEmpty());
    assertTrue(handling.aspectSpecForData(registry, "chart", RETIRED_ASPECT).isPresent());
    assertTrue(handling.referencesUnknownEntityType(registry, RETIRED_ENTITY));
    // A urn whose key nests a retired entity type, such as a schema field of one.
    assertTrue(
        handling.referencesUnknownEntityType(
            registry, UrnUtils.getUrn("urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col)")));
    assertFalse(handling.referencesUnknownEntityType(registry, CHART));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testReferencesToRetiredEntityTypesAreStrippedOnReadAndKeptOnWriteWhateverTheFlags(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    Ownership read = ownership(RETIRED_ENTITY_URN, ALICE);
    assertEquals(
        handling.stripReporting(ownership(RETIRED_ENTITY_URN, ALICE), registry),
        new UnknownEntityUrnStripper.StripResult(1, true));
    assertTrue(handling.aspectReferencesUnknownEntityType(read, registry));
    assertTrue(handling.isFromNewerVersion(read, null, null, registry));
    assertEquals(handling.stripUnknownReferences(read, registry), 1);
    assertEquals(read, ownership(ALICE));

    // A write that leaves the reference out keeps the stored one.
    Ownership write = ownership(ALICE);
    assertEquals(
        handling
            .mergeStoredReferences(
                write, () -> ownership(RETIRED_ENTITY_URN, ALICE), registry, false)
            .preserved(),
        1);
    assertEquals(write.getOwners().size(), 2);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testAWriteThatRemovesRetiredReferencesDropsOnlyThoseWhateverTheFlags(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    // The write leaves out a stored retired reference and one only a newer version knows.
    Ownership write = ownership(ALICE);
    UnknownReferenceMerger.MergeResult result =
        handling.mergeStoredReferences(
            write, () -> ownership(RETIRED_ENTITY_URN, NEWER_URN, ALICE), registry, true);

    assertEquals(result.added(), Set.of());
    if (mode.toleratesUnknownEntityAspect()) {
      assertEquals(result.preserved(), 1);
      assertEquals(owners(write), List.of(ALICE, NEWER_URN));
    } else {
      assertEquals(result.preserved(), 0);
      assertEquals(owners(write), List.of(ALICE));
    }

    // Adding a retired reference is still reported, so the caller rejects it.
    assertEquals(
        handling
            .mergeStoredReferences(
                ownership(RETIRED_ENTITY_URN, ALICE), () -> ownership(ALICE), registry, true)
            .added(),
        Set.of(RETIRED_ENTITY_URN));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testNamesThatAreNotRetiredGetTheWrappedHandlingsAnswer(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    assertSameAnswersAsTheWrappedHandling(NEWER_TYPE, NEWER_URN);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testWithNothingRetiredEveryNameGetsTheWrappedHandlingsAnswer(
      UnknownDataHandlingModes.Mode mode) {
    when(registry.getRetiredNames()).thenReturn(RetiredNames.EMPTY);
    mode.use();
    assertSameAnswersAsTheWrappedHandling(RETIRED_ENTITY_TYPE, RETIRED_ENTITY_URN);
  }

  private void assertSameAnswersAsTheWrappedHandling(String entityType, String urn) {
    UnknownDataHandling handling = UnknownDataHandlings.handling();
    UnknownDataHandling wrapped = UnknownDataHandlingsForTests.unwrapped();

    assertEquals(
        handling.toleratesUnknown(registry, entityType, null),
        wrapped.toleratesUnknownEntityAspect());
    assertEquals(
        handling.isUnknown(registry, entityType, null),
        wrapped.isUnknown(registry, entityType, null));
    assertEquals(
        handling.isUnknown(registry, "dataset", "aspectFromNewerBuild"),
        wrapped.isUnknown(registry, "dataset", "aspectFromNewerBuild"));
    assertEquals(
        handling.isUnknownUrn(registry, urn, null), wrapped.isUnknownUrn(registry, urn, null));
    assertEquals(
        outcome(() -> handling.entitySpecForData(registry, entityType)),
        outcome(() -> wrapped.entitySpecForData(registry, entityType)));
    assertEquals(
        outcome(() -> handling.aspectSpecForData(registry, "dataset", "aspectFromNewerBuild")),
        outcome(() -> wrapped.aspectSpecForData(registry, "dataset", "aspectFromNewerBuild")));
    assertEquals(
        handling.referencesUnknownEntityType(registry, UrnUtils.getUrn(urn)),
        wrapped.referencesUnknownEntityType(registry, UrnUtils.getUrn(urn)));
    assertEquals(
        handling.aspectReferencesUnknownEntityType(ownership(urn), registry),
        wrapped.aspectReferencesUnknownEntityType(ownership(urn), registry));
    assertEquals(
        handling.isFromNewerVersion(ownership(urn), null, null, registry),
        wrapped.isFromNewerVersion(ownership(urn), null, null, registry));
    Ownership strippedByHandling = ownership(urn, ALICE);
    Ownership strippedByWrapped = ownership(urn, ALICE);
    assertEquals(
        handling.stripUnknownReferences(strippedByHandling, registry),
        wrapped.stripUnknownReferences(strippedByWrapped, registry));
    assertEquals(strippedByHandling, strippedByWrapped);
    assertEquals(
        handling.stripReporting(ownership(urn, ALICE), registry),
        wrapped.stripReporting(ownership(urn, ALICE), registry));
    Ownership mergedByHandling = ownership(ALICE);
    Ownership mergedByWrapped = ownership(ALICE);
    assertEquals(
        handling.mergeStoredReferences(
            mergedByHandling, () -> ownership(urn, ALICE), registry, false),
        wrapped.mergeStoredReferences(
            mergedByWrapped, () -> ownership(urn, ALICE), registry, false));
    assertEquals(mergedByHandling, mergedByWrapped);
  }

  /** Whether the lookup found a spec, or the exception it threw. */
  private static Object outcome(Supplier<Optional<?>> lookup) {
    try {
      return lookup.get().isPresent();
    } catch (RuntimeException e) {
      return e.getClass();
    }
  }

  private static List<String> owners(Ownership ownership) {
    return ownership.getOwners().stream().map(owner -> owner.getOwner().toString()).toList();
  }

  private static Ownership ownership(String... owners) {
    return new Ownership()
        .setOwners(
            new OwnerArray(
                Arrays.stream(owners)
                    .map(
                        owner ->
                            new Owner()
                                .setOwner(UrnUtils.getUrn(owner))
                                .setType(OwnershipType.DATAOWNER))
                    .toList()))
        .setLastModified(new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn(ALICE)));
  }

  private void verifyCountedAsRetired(int skips) {
    verify(metricUtils, times(skips))
        .increment(RetiredNameSkippingHandlingTest.class, UnknownDataGuard.SKIPPED_METRIC, 1);
    verify(metricUtils, times(skips))
        .incrementMicrometer(
            UnknownDataGuard.SKIPPED_METRIC,
            1,
            UnknownDataGuard.SITE_TAG,
            RetiredNameSkippingHandlingTest.class.getSimpleName(),
            UnknownDataGuard.REASON_TAG,
            UnknownDataGuard.REASON_RETIRED);
  }

  private static EntitySpec withKey(EntitySpec entitySpec, RecordDataSchema keySchema) {
    AspectSpec key = mock(AspectSpec.class);
    when(key.getPegasusSchema()).thenReturn(keySchema);
    when(entitySpec.getKeyAspectSpec()).thenReturn(key);
    return entitySpec;
  }
}
