package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.when;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.key.VersionSetKey;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionPropertiesValidatorTest {

  private static final String ENTITY_TYPE = "dataset";
  private static final Urn MANAGED_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(managed,dataset)");
  private static final Urn LEXICOGRAPHIC_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(lexicographic,dataset)");
  private static final Urn NEWER_SCHEME_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(newerScheme,dataset)");
  private static final Urn ML_MODEL_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(managed,mlModel)");
  private static final Urn TEST_ENTITY_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,SampleHiveDataset,PROD)");
  private static final Urn SNAPSHOT_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(snapshots,dataset)");

  private SearchRetriever mockSearchRetriever;
  private MockAspectRetriever mockAspectRetriever;
  private GraphRetriever mockGraphRetriever;
  private RetrieverContext retrieverContext;

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setup() {
    mockSearchRetriever = Mockito.mock(SearchRetriever.class);
    when(mockSearchRetriever.scroll(
            anyList(), any(), nullable(String.class), anyInt(), anyList(), any()))
        .thenReturn(new ScrollResult().setEntities(new SearchEntityArray()));
    mockGraphRetriever = Mockito.mock(GraphRetriever.class);

    // Initialize mock aspect retriever with version set data
    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(
        MANAGED_VERSION_SET_URN,
        Arrays.asList(
            new VersionSetKey().setEntityType(DATASET_ENTITY_NAME),
            new VersionSetProperties()
                .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)));
    data.put(
        LEXICOGRAPHIC_VERSION_SET_URN,
        Arrays.asList(
            new VersionSetKey().setEntityType(DATASET_ENTITY_NAME),
            new VersionSetProperties().setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)));
    data.put(
        ML_MODEL_VERSION_SET_URN,
        Arrays.asList(
            new VersionSetKey().setEntityType(ML_MODEL_ENTITY_NAME),
            new VersionSetProperties().setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)));
    data.put(
        SNAPSHOT_VERSION_SET_URN,
        Arrays.asList(
            new VersionSetKey().setEntityType(DATASET_ENTITY_NAME),
            new VersionSetProperties()
                .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
                .setHead(TEST_ENTITY_URN)));
    VersionSetProperties newerScheme = new VersionSetProperties();
    newerScheme.data().put("versioningScheme", "SCHEME_FROM_NEWER_BUILD");
    data.put(
        NEWER_SCHEME_VERSION_SET_URN,
        Arrays.asList(new VersionSetKey().setEntityType(DATASET_ENTITY_NAME), newerScheme));
    mockAspectRetriever = new MockAspectRetriever(data);
    mockAspectRetriever.setEntityRegistry(new TestEntityRegistry());

    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .aspectRetriever(mockAspectRetriever)
            .searchRetriever(mockSearchRetriever)
            .graphRetriever(mockGraphRetriever)
            .build();
  }

  @Test
  public void testValidVersionProperties() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(MANAGED_VERSION_SET_URN);
    properties.setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);
    properties.setSortId("ABCDEFGH"); // Valid 8-char uppercase alpha
    properties.setVersion(new VersionTag().setVersionTag("123"));

    Stream<AspectValidationException> validationResult =
        VersionPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
            retrieverContext);

    Assert.assertTrue(validationResult.findAny().isEmpty());
  }

  @Test
  public void testInvalidSortId() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(MANAGED_VERSION_SET_URN);
    properties.setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);
    properties.setSortId("123"); // Invalid - not 8 chars, not alpha
    properties.setVersion(new VersionTag().setVersionTag("123"));

    Stream<AspectValidationException> validationResult =
        VersionPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
            retrieverContext);

    AspectValidationException exception = validationResult.findAny().get();
    Assert.assertNotNull(exception);
    Assert.assertTrue(exception.getMessage().contains("Invalid sortID for Versioning Scheme"));
  }

  @Test
  public void testSortIdValidLexicographic() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(LEXICOGRAPHIC_VERSION_SET_URN);
    properties.setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
    properties.setSortId("123");
    properties.setVersion(new VersionTag().setVersionTag("123"));

    Stream<AspectValidationException> validationResult =
        VersionPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
            retrieverContext);

    var exceptions = validationResult.findAny();
    Assert.assertTrue(
        exceptions.isEmpty(), exceptions.map(AspectValidationException::getMessage).orElse(null));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testVersionSetWithSchemeFromNewerVersionIsRejected(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    // A version set a newer version created with a scheme this version doesn't know (read after a
    // rollback): adding a version is still rejected. Accepting it would let the version-set side
    // effect replace that scheme with the new version's, losing the newer version's value.
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(NEWER_SCHEME_VERSION_SET_URN);
    properties.setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
    properties.setSortId("123");
    properties.setVersion(new VersionTag().setVersionTag("123"));

    var exceptions =
        VersionPropertiesValidator.validatePropertiesUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
                retrieverContext)
            .findAny();

    Assert.assertTrue(exceptions.isPresent());
  }

  @Test
  public void testVersioningSchemeMismatch() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(MANAGED_VERSION_SET_URN);
    properties.setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
    properties.setSortId("ABCDEFGH");
    properties.setVersion(new VersionTag().setVersionTag("123"));

    Stream<AspectValidationException> validationResult =
        VersionPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
            retrieverContext);

    AspectValidationException exception = validationResult.findAny().get();
    Assert.assertNotNull(exception);
    Assert.assertTrue(
        exception.getMessage().contains("Versioning Scheme does not match Version Set properties"));
  }

  @Test
  public void testNonexistentVersionSet() {
    // Non-existent version set gets created by VersionPropertiesSideEffect
    Urn nonexistentUrn = UrnUtils.getUrn("urn:li:versionSet:(nonexistent,dataset)");

    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(nonexistentUrn);
    properties.setSortId("abc");
    properties.setVersion(new VersionTag().setVersionTag("123"));

    Stream<AspectValidationException> validationResult =
        VersionPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
            retrieverContext);

    var exceptions = validationResult.findAny();
    Assert.assertTrue(
        exceptions.isEmpty(), exceptions.map(AspectValidationException::getMessage).orElse(null));
  }

  @Test
  public void testEntityTypeMismatch() {
    VersionSetProperties versionSetProperties = new VersionSetProperties();
    versionSetProperties.setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);

    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(ML_MODEL_VERSION_SET_URN);
    properties.setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
    properties.setSortId("ABCDEFGH");
    properties.setVersion(new VersionTag().setVersionTag("123"));

    Stream<AspectValidationException> validationResult =
        VersionPropertiesValidator.validatePropertiesUpserts(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
            retrieverContext);

    AspectValidationException exception = validationResult.findAny().get();
    Assert.assertNotNull(exception);
    Assert.assertTrue(
        exception.getMessage().contains("Version Set specified entity type does not match"));
  }

  @Test
  public void testIsLatestFieldSpecified() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(MANAGED_VERSION_SET_URN);
    properties.setSortId("ABCDEFGH");
    properties.setIsLatest(true); // Should not be specified

    Stream<AspectValidationException> validationResult =
        VersionPropertiesValidator.validatePropertiesProposals(
            OperationFingerprint.EMPTY,
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()));

    AspectValidationException exception = validationResult.findAny().get();
    Assert.assertNotNull(exception);
    Assert.assertTrue(exception.getMessage().contains("IsLatest should not be specified"));
  }

  @Test
  public void testClientCannotMarkVersionAsSnapshot() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(MANAGED_VERSION_SET_URN);
    properties.setSortId("ABCDEFGH");
    properties.setIsSnapshot(true);

    Assert.assertTrue(
        VersionPropertiesValidator.validatePropertiesProposals(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()))
            .findAny()
            .isPresent());
  }

  @Test
  public void testSnapshotWriterMayMarkVersionAsSnapshot() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(MANAGED_VERSION_SET_URN);
    properties.setSortId("ABCDEFGH");
    properties.setIsSnapshot(true);
    OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    Assert.assertTrue(
        VersionPropertiesValidator.validatePropertiesProposals(
                exempt,
                TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()))
            .findAny()
            .isEmpty());
  }

  /**
   * Restore and system-update replay stored versionProperties, which carry the isLatest and
   * isSnapshot values the side effects computed. Goes through the validator's entry point, as
   * AspectsBatchImpl.build does.
   */
  @Test
  public void testSystemUpdateMayReplayServerFields() {
    VersionProperties stored = new VersionProperties();
    stored.setVersionSet(MANAGED_VERSION_SET_URN);
    stored.setSortId("ABCDEFGH");
    stored.setIsLatest(true);
    stored.setIsSnapshot(true);
    OperationFingerprint system = TestOperationContexts.systemContextNoSearchAuthorization();

    Assert.assertTrue(
        validator()
            .validateProposed(
                system, List.of(itemFrom(stored, SYSTEM_UPDATE_SOURCE)), retrieverContext, null)
            .findAny()
            .isEmpty());
    Assert.assertEquals(
        validator()
            .validateProposed(system, List.of(itemFrom(stored, "ui")), retrieverContext, null)
            .count(),
        2);
  }

  @Test
  public void testClientCannotSetIsLatest() {
    VersionProperties properties = new VersionProperties();
    properties.setVersionSet(MANAGED_VERSION_SET_URN);
    properties.setSortId("ABCDEFGH");
    properties.setIsLatest(true);

    Assert.assertTrue(
        validator()
            .validateProposed(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry()),
                retrieverContext,
                null)
            .findAny()
            .isPresent());
  }

  /** Registered as in {@code SpringStandardPluginConfiguration}. */
  private static VersionPropertiesValidator validator() {
    return new VersionPropertiesValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(VersionPropertiesValidator.class.getName())
                .enabled(true)
                .supportedOperations(
                    List.of("UPSERT", "UPDATE", "PATCH", "CREATE", "CREATE_ENTITY"))
                .supportedEntityAspectNames(
                    List.of(
                        AspectPluginConfig.EntityAspectName.builder()
                            .entityName("*")
                            .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                            .build()))
                .build());
  }

  private static TestMCP itemFrom(VersionProperties properties, String appSource) {
    TestMCP item =
        (TestMCP)
            TestMCP.ofOneUpsertItem(TEST_ENTITY_URN, properties, new TestEntityRegistry())
                .iterator()
                .next();
    item.setSystemMetadata(
        new SystemMetadata().setProperties(new StringMap(Map.of(APP_SOURCE, appSource))));
    return item;
  }

  @Test
  public void testHeadsVersionPropertiesCanOnlyBeDeletedByAnExemptWriter() {
    final RetrieverContext retrieverContext = Mockito.mock(RetrieverContext.class);
    final AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    Mockito.when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(), Mockito.eq(TEST_ENTITY_URN), Mockito.eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(labelled(VersionSnapshotMarker.HEAD_LABEL).data()));
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(),
                Mockito.eq(SNAPSHOT_VERSION_SET_URN),
                Mockito.eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(new VersionSetProperties().setHead(TEST_ENTITY_URN).data()));
    final BatchItem delete = Mockito.mock(BatchItem.class);
    Mockito.when(delete.getUrn()).thenReturn(TEST_ENTITY_URN);
    Mockito.when(delete.getChangeType()).thenReturn(ChangeType.DELETE);
    final OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    Assert.assertEquals(
        VersionPropertiesValidator.validateHeadDeletes(
                OperationFingerprint.EMPTY, List.of(delete), retrieverContext)
            .count(),
        1);
    Assert.assertTrue(
        VersionPropertiesValidator.validateHeadDeletes(exempt, List.of(delete), retrieverContext)
            .findAny()
            .isEmpty());

    // A version labelled HEAD in a set without snapshots is ordinary and can be unlinked.
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(), Mockito.eq(TEST_ENTITY_URN), Mockito.eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(
            new Aspect(
                labelledIn(MANAGED_VERSION_SET_URN, VersionSnapshotMarker.HEAD_LABEL).data()));
    Assert.assertTrue(
        VersionPropertiesValidator.validateHeadDeletes(
                OperationFingerprint.EMPTY, List.of(delete), retrieverContext)
            .findAny()
            .isEmpty());

    // Any other version can still be unlinked.
    Mockito.when(
            aspectRetriever.getLatestAspectObject(
                any(), Mockito.eq(TEST_ENTITY_URN), Mockito.eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(labelled("v1").data()));
    Assert.assertTrue(
        VersionPropertiesValidator.validateHeadDeletes(
                OperationFingerprint.EMPTY, List.of(delete), retrieverContext)
            .findAny()
            .isEmpty());
  }

  private static VersionProperties labelled(String label) {
    return labelledIn(SNAPSHOT_VERSION_SET_URN, label);
  }

  private static VersionProperties labelledIn(Urn versionSet, String label) {
    return new VersionProperties()
        .setVersionSet(versionSet)
        .setSortId("ABCDEFGH")
        .setVersion(new VersionTag().setVersionTag(label));
  }

  /** A write as pre-commit validation sees it: the merged value, so a PATCH looks the same. */
  private static ChangeMCP change(VersionProperties stored, VersionProperties proposed) {
    final ChangeMCP item = Mockito.mock(ChangeMCP.class);
    Mockito.when(item.getUrn()).thenReturn(TEST_ENTITY_URN);
    Mockito.when(item.getAspectName()).thenReturn(VERSION_PROPERTIES_ASPECT_NAME);
    Mockito.when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    Mockito.when(item.getAspect(VersionProperties.class)).thenReturn(proposed);
    Mockito.when(item.getPreviousAspect(VersionProperties.class)).thenReturn(stored);
    return item;
  }

  private boolean rejected(
      OperationFingerprint ctx, VersionProperties stored, VersionProperties proposed) {
    return VersionPropertiesValidator.validateReservedFields(
            ctx, List.of(change(stored, proposed)), retrieverContext)
        .findAny()
        .isPresent();
  }

  @Test
  public void testClientCannotLabelAVersionHeadOrLatest() {
    for (String label : List.of("HEAD", "head", "latest")) {
      Assert.assertTrue(rejected(OperationFingerprint.EMPTY, null, labelled(label)), label);
      Assert.assertTrue(
          rejected(OperationFingerprint.EMPTY, labelled("1"), labelled(label)), label);
    }
  }

  @Test
  public void testSetWithoutHeadKeepsFreeTextLabels() {
    for (String label : List.of("HEAD", "latest")) {
      Assert.assertFalse(
          rejected(
              OperationFingerprint.EMPTY,
              labelledIn(MANAGED_VERSION_SET_URN, "1"),
              labelledIn(MANAGED_VERSION_SET_URN, label)),
          label);
    }
    // A version labelled HEAD before snapshots existed is an ordinary version and can be
    // relabelled.
    Assert.assertFalse(
        rejected(
            OperationFingerprint.EMPTY,
            labelledIn(MANAGED_VERSION_SET_URN, "HEAD"),
            labelledIn(MANAGED_VERSION_SET_URN, "1")));
  }

  @Test
  public void testClientCannotRelabelHead() {
    Assert.assertTrue(rejected(OperationFingerprint.EMPTY, labelled("HEAD"), labelled("x")));
    // HEAD taking another reserved label breaks one rule, not two.
    Assert.assertEquals(
        VersionPropertiesValidator.validateReservedFields(
                OperationFingerprint.EMPTY,
                List.of(change(labelled("HEAD"), labelled("latest"))),
                retrieverContext)
            .count(),
        1);
  }

  private long upsertErrors(
      OperationFingerprint ctx, VersionProperties stored, VersionProperties proposed) {
    return VersionPropertiesValidator.validatePropertiesUpserts(
            ctx,
            TestMCP.ofOneMCP(TEST_ENTITY_URN, stored, proposed, new TestEntityRegistry()),
            retrieverContext)
        .count();
  }

  private static VersionProperties versionIn(
      Urn versionSet, VersioningScheme scheme, String label) {
    return new VersionProperties()
        .setVersionSet(versionSet)
        .setVersioningScheme(scheme)
        .setSortId("AAAAAAAA")
        .setVersion(new VersionTag().setVersionTag(label));
  }

  @Test
  public void testHeadCannotMoveToAnotherVersionSet() {
    VersioningScheme scheme = VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB;
    VersionProperties head = versionIn(SNAPSHOT_VERSION_SET_URN, scheme, "HEAD");
    Urn setThatDoesNotExistYet = UrnUtils.getUrn("urn:li:versionSet:(new,dataset)");

    Assert.assertEquals(
        upsertErrors(
            OperationFingerprint.EMPTY, head, versionIn(MANAGED_VERSION_SET_URN, scheme, "HEAD")),
        1,
        "HEAD moves to a set without a HEAD");
    Assert.assertEquals(
        upsertErrors(
            OperationFingerprint.EMPTY, head, versionIn(MANAGED_VERSION_SET_URN, scheme, "1")),
        1,
        "HEAD moves and drops its label in the same write");
    Assert.assertEquals(
        upsertErrors(
            OperationFingerprint.EMPTY, head, versionIn(setThatDoesNotExistYet, scheme, "1")),
        1,
        "HEAD moves to a set that does not exist yet");
    Assert.assertEquals(
        upsertErrors(snapshotService(), head, versionIn(MANAGED_VERSION_SET_URN, scheme, "1")),
        0,
        "the snapshot service is exempt");
  }

  @Test
  public void testVersionLabelledHeadThatIsNotHeadMayMove() {
    Assert.assertEquals(
        upsertErrors(
            OperationFingerprint.EMPTY,
            versionIn(
                MANAGED_VERSION_SET_URN,
                VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB,
                "HEAD"),
            versionIn(
                LEXICOGRAPHIC_VERSION_SET_URN, VersioningScheme.LEXICOGRAPHIC_STRING, "HEAD")),
        0);
  }

  @Test
  public void testWriteThatKeepsHeadsLabelIsAccepted() {
    Assert.assertFalse(rejected(OperationFingerprint.EMPTY, labelled("HEAD"), labelled("HEAD")));
  }

  @Test
  public void testClientCannotChangeIsSnapshot() {
    Assert.assertTrue(
        rejected(OperationFingerprint.EMPTY, labelled("1"), labelled("1").setIsSnapshot(true)));
    Assert.assertTrue(
        rejected(OperationFingerprint.EMPTY, labelled("1").setIsSnapshot(true), labelled("1")));
  }

  @Test
  public void testSnapshotWriterMayLabelHead() {
    OperationFingerprint exempt =
        VersionSnapshotWriters.markExempt(
            TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");

    Assert.assertFalse(
        rejected(exempt, null, labelled(VersionSnapshotMarker.HEAD_LABEL).setIsSnapshot(false)));
  }

  private static final Urn SNAPSHOT_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(snapshots,dataset)");
  private static final Urn HEAD_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,head,PROD)");

  private void storeSnapshotSet() {
    Map<Urn, List<RecordTemplate>> data = new HashMap<>();
    data.put(
        SNAPSHOT_SET_URN,
        Arrays.asList(
            new VersionSetKey().setEntityType(DATASET_ENTITY_NAME),
            new VersionSetProperties()
                .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
                .setHead(HEAD_URN)
                .setLatest(HEAD_URN)));
    mockAspectRetriever = new MockAspectRetriever(data);
    mockAspectRetriever.setEntityRegistry(new TestEntityRegistry());
    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .aspectRetriever(mockAspectRetriever)
            .searchRetriever(mockSearchRetriever)
            .graphRetriever(mockGraphRetriever)
            .build();
  }

  private static VersionProperties snapshotSetMember(String label) {
    return new VersionProperties()
        .setVersionSet(SNAPSHOT_SET_URN)
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setSortId("AAAAAAAA")
        .setVersion(new VersionTag().setVersionTag(label));
  }

  private static OperationFingerprint snapshotService() {
    return VersionSnapshotWriters.markExempt(
        TestOperationContexts.systemContextNoSearchAuthorization(), "test-writer");
  }

  @Test
  public void testUserCannotJoinASetThatHasAHead() {
    storeSnapshotSet();
    VersionProperties member = snapshotSetMember("manual");

    Assert.assertEquals(
        VersionPropertiesValidator.validatePropertiesUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(TEST_ENTITY_URN, member, new TestEntityRegistry()),
                retrieverContext)
            .count(),
        1);
    Assert.assertEquals(
        VersionPropertiesValidator.validatePropertiesUpserts(
                snapshotService(),
                TestMCP.ofOneMCP(TEST_ENTITY_URN, member, new TestEntityRegistry()),
                retrieverContext)
            .count(),
        0);
  }

  @Test
  public void testHeadVersionPropertiesChangeOnlyThroughTheServer() {
    storeSnapshotSet();
    VersionProperties head = snapshotSetMember("HEAD");
    VersionProperties changedHead = snapshotSetMember("HEAD").setSortId("AAAAAAAB");

    Assert.assertEquals(
        VersionPropertiesValidator.validatePropertiesUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(HEAD_URN, head, changedHead, new TestEntityRegistry()),
                retrieverContext)
            .count(),
        1,
        "a user cannot change HEAD's versionProperties");
    Assert.assertEquals(
        VersionPropertiesValidator.validatePropertiesUpserts(
                OperationFingerprint.EMPTY,
                TestMCP.ofOneMCP(
                    HEAD_URN, head, snapshotSetMember("HEAD"), new TestEntityRegistry()),
                retrieverContext)
            .count(),
        0,
        "an identical re-write passes");
    Assert.assertEquals(
        VersionPropertiesValidator.validatePropertiesUpserts(
                snapshotService(),
                TestMCP.ofOneMCP(HEAD_URN, head, changedHead, new TestEntityRegistry()),
                retrieverContext)
            .count(),
        0);
  }
}
