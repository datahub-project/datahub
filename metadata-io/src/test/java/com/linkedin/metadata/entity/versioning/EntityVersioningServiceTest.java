package com.linkedin.metadata.entity.versioning;

import static com.linkedin.metadata.Constants.INITIAL_VERSION_SORT_ID;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SORT_ID_FIELD_NAME;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.context.OperationFingerprint;
import com.linkedin.common.FabricType;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.lifecycle.LifecycleStageSettings;
import com.linkedin.lifecycle.LifecycleStageTypeInfo;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityServiceAspectRetriever;
import com.linkedin.metadata.entity.RollbackResult;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.TestEntityRegistry;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotLimits;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.PegasusUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class EntityVersioningServiceTest {

  private EntityVersioningServiceImpl versioningService;
  private EntityService mockEntityService;
  private OperationContext mockOpContext;
  private AspectRetriever mockAspectRetriever;
  private CachingAspectRetriever mockCachingAspectRetriever;
  private SearchRetriever mockSearchRetriever;
  private static Urn TEST_VERSION_SET_URN = UrnUtils.getUrn("urn:li:versionSet:(123456,dataset)");
  private static Urn TEST_DATASET_URN =
      new DatasetUrn(new DataPlatformUrn("kafka"), "myDataset", FabricType.PROD);
  private static Urn TEST_DATASET_URN_2 =
      new DatasetUrn(new DataPlatformUrn("hive"), "myHiveDataset", FabricType.PROD);
  private static Urn TEST_DATASET_URN_3 =
      new DatasetUrn(new DataPlatformUrn("hive"), "myHiveDataset2", FabricType.PROD);
  private static Urn TEST_GLOSSARY_VERSION_SET_URN =
      UrnUtils.getUrn("urn:li:versionSet:(kpi-revenue,glossaryTerm)");
  private static Urn TEST_GLOSSARY_TERM_V1_URN = UrnUtils.getUrn("urn:li:glossaryTerm:KpiRevenue");
  private static Urn TEST_GLOSSARY_TERM_V2_URN =
      UrnUtils.getUrn("urn:li:glossaryTerm:KpiRevenue_v2");

  @BeforeMethod
  public void setup() throws EntityRegistryException {
    mockEntityService = mock(EntityService.class);
    final EntityRegistry snapshotEntityRegistry = new TestEntityRegistry();
    final EntityRegistry configEntityRegistry =
        new ConfigEntityRegistry(
            Snapshot.class.getClassLoader().getResourceAsStream("entity-registry.yml"));
    final EntityRegistry testEntityRegistry =
        new MergedEntityRegistry(snapshotEntityRegistry).apply(configEntityRegistry);
    mockAspectRetriever = mock(EntityServiceAspectRetriever.class);
    mockCachingAspectRetriever = mock(CachingAspectRetriever.class);
    mockSearchRetriever = mock(SearchRetriever.class);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(testEntityRegistry);
    // Create authentication using the actual SYSTEM_ACTOR to bypass actor validation
    Authentication systemAuth =
        new Authentication(new Actor(ActorType.USER, "__datahub_system"), "");

    mockOpContext =
        TestOperationContexts.systemContext(
            null,
            () -> systemAuth,
            null,
            () -> testEntityRegistry,
            () ->
                RetrieverContext.builder()
                    .aspectRetriever(mockAspectRetriever)
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(mockSearchRetriever)
                    .cachingAspectRetriever(mockCachingAspectRetriever)
                    .build(),
            null,
            opContext ->
                ((EntityServiceAspectRetriever) opContext.getAspectRetriever())
                    .setSystemOperationContext(opContext),
            null);
    versioningService =
        new EntityVersioningServiceImpl(
            mockEntityService,
            mockOpContext,
            mock(VersionSnapshotRules.class),
            new VersionSnapshotLimits(5000, 50000, 200000, 5000, false),
            true);
  }

  @Test
  public void testLinkLatestVersionNewVersionSet() throws Exception {
    VersionPropertiesInput input =
        new VersionPropertiesInput("Test comment", "Test label", 123456789L, "testCreator");
    // Mock version set doesn't exist
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_VERSION_SET_URN, false));

    // Capture the proposals
    ArgumentCaptor<MetadataChangeProposal> aspectsCaptor =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    when(mockEntityService.ingestProposal(
            eq(mockOpContext), aspectsCaptor.capture(), any(), eq(false)))
        .thenReturn(null);

    // Execute
    versioningService.linkLatestVersion(
        mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN, input);

    // Verify
    List<MetadataChangeProposal> capturedAspects = aspectsCaptor.getAllValues();
    MetadataChangeProposal versionPropertiesProposal =
        capturedAspects.stream()
            .filter(mcpItem -> VERSION_PROPERTIES_ASPECT_NAME.equals(mcpItem.getAspectName()))
            .collect(Collectors.toList())
            .get(0);
    VersionProperties versionProps =
        GenericRecordUtils.deserializeAspect(
            versionPropertiesProposal.getAspect().getValue(),
            versionPropertiesProposal.getAspect().getContentType(),
            VersionProperties.class);

    // Verify VersionProperties has initial sort ID
    assertEquals(versionProps.getSortId(), INITIAL_VERSION_SORT_ID);
    assertEquals(versionProps.getComment(), "Test comment");
    assertEquals(versionProps.getVersionSet(), TEST_VERSION_SET_URN);
  }

  @Test
  public void testLinkInvalidVersioningScheme() throws Exception {
    VersionPropertiesInput input =
        new VersionPropertiesInput("Test comment", "Test label", 123456789L, "testCreator");
    // Mock version set exists with invalid versioning scheme
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_VERSION_SET_URN, true));
    VersionSetProperties existingVersionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setLatest(TEST_DATASET_URN);
    SystemAspect mockVersionSetPropertiesAspect = mock(SystemAspect.class);
    when(mockVersionSetPropertiesAspect.getRecordTemplate()).thenReturn(existingVersionSetProps);
    when(mockVersionSetPropertiesAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class), eq(TEST_VERSION_SET_URN), anyString()))
        .thenReturn(mockVersionSetPropertiesAspect);

    // Execute
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          versioningService.linkLatestVersion(
              mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN, input);
        });
  }

  @Test
  public void testLinkLatestVersionExistingVersionSet() throws Exception {

    VersionPropertiesInput input =
        new VersionPropertiesInput("Test comment", "Label2", 123456789L, "testCreator");

    // Mock version set exists
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_VERSION_SET_URN, true));

    // Mock existing version set properties
    VersionSetProperties existingVersionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN);
    SystemAspect mockVersionSetPropertiesAspect = mock(SystemAspect.class);
    when(mockVersionSetPropertiesAspect.getRecordTemplate()).thenReturn(existingVersionSetProps);
    when(mockVersionSetPropertiesAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class), eq(TEST_VERSION_SET_URN), anyString()))
        .thenReturn(mockVersionSetPropertiesAspect);

    // Mock existing version properties with a sort ID
    VersionProperties existingVersionProps =
        new VersionProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setSortId("AAAAAAAA")
            .setVersion(new VersionTag().setVersionTag("Label1"))
            .setVersionSet(TEST_VERSION_SET_URN);
    SystemAspect mockVersionPropertiesAspect = mock(SystemAspect.class);
    when(mockVersionPropertiesAspect.getRecordTemplate()).thenReturn(existingVersionProps);
    when(mockVersionPropertiesAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class), eq(TEST_DATASET_URN), anyString()))
        .thenReturn(mockVersionPropertiesAspect);

    // Capture the proposals
    ArgumentCaptor<MetadataChangeProposal> aspectsCaptor =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    when(mockEntityService.ingestProposal(
            eq(mockOpContext), aspectsCaptor.capture(), any(), eq(false)))
        .thenReturn(null);

    // Execute
    versioningService.linkLatestVersion(
        mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN_2, input);

    // Verify
    List<MetadataChangeProposal> capturedAspects = aspectsCaptor.getAllValues();
    MetadataChangeProposal versionPropertiesProposal =
        capturedAspects.stream()
            .filter(mcpItem -> VERSION_PROPERTIES_ASPECT_NAME.equals(mcpItem.getAspectName()))
            .collect(Collectors.toList())
            .get(0);
    VersionProperties versionProps =
        GenericRecordUtils.deserializeAspect(
            versionPropertiesProposal.getAspect().getValue(),
            versionPropertiesProposal.getAspect().getContentType(),
            VersionProperties.class);

    // Verify VersionProperties has incremented sort ID
    assertEquals(versionProps.getSortId(), "AAAAAAAB");
    assertEquals(versionProps.getComment(), "Test comment");
    assertEquals(versionProps.getVersionSet(), TEST_VERSION_SET_URN);
  }

  @Test
  public void testUnlinkInitialVersion() throws Exception {

    // Mock version properties aspect
    VersionProperties versionProps =
        new VersionProperties()
            .setVersionSet(TEST_VERSION_SET_URN)
            .setSortId(INITIAL_VERSION_SORT_ID);
    SystemAspect mockVersionPropsAspect = mock(SystemAspect.class);
    when(mockVersionPropsAspect.getRecordTemplate()).thenReturn(versionProps);
    when(mockVersionPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionPropsAspect);
    VersionSetProperties versionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN);
    SystemAspect mockVersionSetPropsAspect = mock(SystemAspect.class);
    when(mockVersionSetPropsAspect.getRecordTemplate()).thenReturn(versionSetProps);
    when(mockVersionSetPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_VERSION_SET_URN),
            eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionSetPropsAspect);

    // Mock delete aspect responses
    RollbackResult versionSetDeleteResult =
        new RollbackResult(
            TEST_VERSION_SET_URN,
            "versionSet",
            VERSION_SET_PROPERTIES_ASPECT_NAME,
            null,
            null,
            null,
            null,
            null,
            false,
            0);
    RollbackResult versionPropsDeleteResult =
        new RollbackResult(
            TEST_DATASET_URN,
            "dataset",
            VERSION_PROPERTIES_ASPECT_NAME,
            null,
            null,
            null,
            null,
            null,
            false,
            0);

    when(mockEntityService.deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true)))
        .thenReturn(Optional.of(versionSetDeleteResult));
    when(mockEntityService.deleteAspect(
            eq(mockOpContext),
            anyString(),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true)))
        .thenReturn(Optional.of(versionPropsDeleteResult));

    // Mock graph retriever response
    SearchEntityArray relatedEntities = new SearchEntityArray();

    ScrollResult scrollResult =
        new ScrollResult().setEntities(relatedEntities).setMetadata(new SearchResultMetadata());
    when(mockSearchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenReturn(scrollResult);

    // Execute
    List<RollbackResult> results =
        versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN);

    // Verify
    assertEquals(results.size(), 2);
    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
  }

  @Test
  public void testUnlinkLatestVersionWithPriorVersion() throws Exception {

    // Mock version properties aspect
    VersionProperties versionProps =
        new VersionProperties()
            .setVersionSet(TEST_VERSION_SET_URN)
            .setSortId("AAAAAAAB"); // Not initial version
    SystemAspect mockVersionPropsAspect = mock(SystemAspect.class);
    when(mockVersionPropsAspect.getRecordTemplate()).thenReturn(versionProps);
    when(mockVersionPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionPropsAspect);

    VersionSetProperties versionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN)
            .setHead(TEST_DATASET_URN_3)
            .setUrnKeyField("name")
            .setLastServerLabel(2L)
            .setCustomProperties(new StringMap(Map.of("owner", "team-a")));
    SystemAspect mockVersionSetPropsAspect = mock(SystemAspect.class);
    when(mockVersionSetPropsAspect.getRecordTemplate()).thenReturn(versionSetProps);
    when(mockVersionSetPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_VERSION_SET_URN),
            eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionSetPropsAspect);

    // Search returns the versions below the unlinked one, highest first
    SearchEntityArray relatedEntities = new SearchEntityArray();
    relatedEntities.add(new SearchEntity().setEntity(TEST_DATASET_URN_2));

    ScrollResult scrollResult =
        new ScrollResult().setEntities(relatedEntities).setMetadata(new SearchResultMetadata());
    when(mockSearchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenReturn(scrollResult);

    // Mock delete aspect response
    RollbackResult versionPropsDeleteResult =
        new RollbackResult(
            TEST_DATASET_URN,
            "dataset",
            VERSION_PROPERTIES_ASPECT_NAME,
            null,
            null,
            null,
            null,
            null,
            false,
            0);
    when(mockEntityService.deleteAspect(
            eq(mockOpContext),
            anyString(),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true)))
        .thenReturn(Optional.of(versionPropsDeleteResult));

    stubMembers(Map.of(TEST_DATASET_URN_2, member("AAAAAAAA")));
    // Execute
    List<RollbackResult> results =
        versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN);

    // Verify
    assertEquals(results.size(), 1);
    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    ArgumentCaptor<AspectsBatch> batchCaptor = ArgumentCaptor.forClass(AspectsBatch.class);
    // The unlink's own move of latest is a named server write, not held to the caller's rule.
    verify(mockEntityService)
        .ingestProposal(
            org.mockito.ArgumentMatchers.argThat(
                ctx ->
                    com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters
                        .isExempt(ctx)),
            batchCaptor.capture(),
            eq(false));
    // Only latest changes; custom properties and the server-managed fields survive.
    VersionSetProperties written =
        batchCaptor.getValue().getMCPItems().get(0).getAspect(VersionSetProperties.class);
    assertEquals(written.getLatest(), TEST_DATASET_URN_2);
    assertEquals(written.getHead(), TEST_DATASET_URN_3);
    assertEquals(written.getUrnKeyField(), "name");
    assertEquals(written.getLastServerLabel(), Long.valueOf(2L));
    assertEquals(written.getCustomProperties().get("owner"), "team-a");
    verify(mockEntityService, never())
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
  }

  @Test
  public void testUnlinkNotLatestVersionWithPriorVersion() throws Exception {

    // Mock version properties aspect
    VersionProperties versionProps =
        new VersionProperties()
            .setVersionSet(TEST_VERSION_SET_URN)
            .setSortId("AAAAAAAB"); // Not initial version
    SystemAspect mockVersionPropsAspect = mock(SystemAspect.class);
    when(mockVersionPropsAspect.getRecordTemplate()).thenReturn(versionProps);
    when(mockVersionPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN_2),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionPropsAspect);

    VersionSetProperties versionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN);
    SystemAspect mockVersionSetPropsAspect = mock(SystemAspect.class);
    when(mockVersionSetPropsAspect.getRecordTemplate()).thenReturn(versionSetProps);
    when(mockVersionSetPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_VERSION_SET_URN),
            eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionSetPropsAspect);

    // Mock graph retriever response
    SearchEntityArray relatedEntities = new SearchEntityArray();
    relatedEntities.add(new SearchEntity().setEntity(TEST_DATASET_URN));
    relatedEntities.add(new SearchEntity().setEntity(TEST_DATASET_URN_2));

    ScrollResult scrollResult =
        new ScrollResult().setEntities(relatedEntities).setMetadata(new SearchResultMetadata());
    when(mockSearchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenReturn(scrollResult);

    // Mock delete aspect response
    RollbackResult versionPropsDeleteResult =
        new RollbackResult(
            TEST_DATASET_URN_2,
            "dataset",
            VERSION_PROPERTIES_ASPECT_NAME,
            null,
            null,
            null,
            null,
            null,
            false,
            0);
    when(mockEntityService.deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN_2.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true)))
        .thenReturn(Optional.of(versionPropsDeleteResult));

    // Execute
    List<RollbackResult> results =
        versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN_2);

    // Verify
    assertEquals(results.size(), 1);
    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN_2.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    verify(mockEntityService, never())
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
  }

  @Test
  public void testUnlinkNotReturnedSingleVersionWithPriorVersion() throws Exception {

    // Mock version properties aspect
    VersionProperties versionProps =
        new VersionProperties()
            .setVersionSet(TEST_VERSION_SET_URN)
            .setSortId("AAAAAAAB"); // Not initial version
    SystemAspect mockVersionPropsAspect = mock(SystemAspect.class);
    when(mockVersionPropsAspect.getRecordTemplate()).thenReturn(versionProps);
    when(mockVersionPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN_2),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionPropsAspect);

    VersionSetProperties versionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN_2);
    SystemAspect mockVersionSetPropsAspect = mock(SystemAspect.class);
    when(mockVersionSetPropsAspect.getRecordTemplate()).thenReturn(versionSetProps);
    when(mockVersionSetPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_VERSION_SET_URN),
            eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionSetPropsAspect);

    // Mock graph retriever response
    SearchEntityArray relatedEntities = new SearchEntityArray();
    relatedEntities.add(new SearchEntity().setEntity(TEST_DATASET_URN));

    ScrollResult scrollResult =
        new ScrollResult().setEntities(relatedEntities).setMetadata(new SearchResultMetadata());
    when(mockSearchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenReturn(scrollResult);

    // Mock delete aspect response
    RollbackResult versionPropsDeleteResult =
        new RollbackResult(
            TEST_DATASET_URN_2,
            "dataset",
            VERSION_PROPERTIES_ASPECT_NAME,
            null,
            null,
            null,
            null,
            null,
            false,
            0);
    when(mockEntityService.deleteAspect(
            eq(mockOpContext),
            anyString(),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true)))
        .thenReturn(Optional.of(versionPropsDeleteResult));

    stubMembers(Map.of(TEST_DATASET_URN, member("AAAAAAAA")));
    // Execute
    List<RollbackResult> results =
        versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN_2);

    // Verify
    assertEquals(results.size(), 1);
    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN_2.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    verify(mockEntityService).ingestProposal(eq(mockOpContext), any(), eq(false));
    verify(mockEntityService, never())
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
  }

  @Test
  public void testUnlinkNotReturnedDoubleVersionWithPriorVersion() throws Exception {

    // Mock version properties aspect
    VersionProperties versionProps =
        new VersionProperties()
            .setVersionSet(TEST_VERSION_SET_URN)
            .setSortId("AAAAAAAB"); // Not initial version
    SystemAspect mockVersionPropsAspect = mock(SystemAspect.class);
    when(mockVersionPropsAspect.getRecordTemplate()).thenReturn(versionProps);
    when(mockVersionPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN_3),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionPropsAspect);

    VersionSetProperties versionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN_3);
    SystemAspect mockVersionSetPropsAspect = mock(SystemAspect.class);
    when(mockVersionSetPropsAspect.getRecordTemplate()).thenReturn(versionSetProps);
    when(mockVersionSetPropsAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_VERSION_SET_URN),
            eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(mockVersionSetPropsAspect);

    // Mock graph retriever response
    SearchEntityArray relatedEntities = new SearchEntityArray();
    relatedEntities.add(new SearchEntity().setEntity(TEST_DATASET_URN));
    relatedEntities.add(new SearchEntity().setEntity(TEST_DATASET_URN_2));

    ScrollResult scrollResult =
        new ScrollResult().setEntities(relatedEntities).setMetadata(new SearchResultMetadata());
    when(mockSearchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenReturn(scrollResult);

    // Mock delete aspect response
    RollbackResult versionPropsDeleteResult =
        new RollbackResult(
            TEST_DATASET_URN_3,
            "dataset",
            VERSION_PROPERTIES_ASPECT_NAME,
            null,
            null,
            null,
            null,
            null,
            false,
            0);
    when(mockEntityService.deleteAspect(
            eq(mockOpContext),
            anyString(),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true)))
        .thenReturn(Optional.of(versionPropsDeleteResult));

    stubMembers(
        Map.of(TEST_DATASET_URN, member("AAAAAAAA"), TEST_DATASET_URN_2, member("AAAAAAAA")));
    // Execute
    List<RollbackResult> results =
        versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN_3);

    // Verify
    assertEquals(results.size(), 1);
    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN_3.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    verify(mockEntityService).ingestProposal(eq(mockOpContext), any(), eq(false));
    verify(mockEntityService, never())
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
  }

  /** A stored member of the test set with this sortId. */
  private static VersionProperties member(String sortId) {
    return new VersionProperties()
        .setVersionSet(TEST_VERSION_SET_URN)
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setVersion(new VersionTag().setVersionTag(sortId))
        .setSortId(sortId)
        .setIsLatest(false);
  }

  /** The primary store's versionProperties of the other members, as a batched read returns them. */
  private void stubMembers(Map<Urn, VersionProperties> members) {
    when(mockAspectRetriever.getLatestAspectObjects(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              final java.util.Set<Urn> urns = invocation.getArgument(1);
              final Map<Urn, Map<String, com.linkedin.entity.Aspect>> result =
                  new java.util.HashMap<>();
              for (Urn urn : urns) {
                if (members.containsKey(urn)) {
                  result.put(
                      urn,
                      Map.of(
                          VERSION_PROPERTIES_ASPECT_NAME,
                          new com.linkedin.entity.Aspect(members.get(urn).data())));
                }
              }
              return result;
            });
  }

  /**
   * Unlinking the latest moves the pointer first, to the rule's pick, then removes the version. The
   * background repair that the removal triggers then finds a valid pointer and writes nothing, so
   * it can't make unlink's own write fail its precondition.
   */
  @Test
  public void testUnlinkLatest_movesPointerBeforeDeletingVersionProperties() throws Exception {
    VersionProperties linked = member("AAAAAAAC").setIsLatest(true);
    SystemAspect linkedAspect = mock(SystemAspect.class);
    when(linkedAspect.getRecordTemplate()).thenReturn(linked);
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN_3),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(linkedAspect);
    VersionSetProperties setProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN_3);
    SystemAspect setAspect = mock(SystemAspect.class);
    when(setAspect.getRecordTemplate()).thenReturn(setProps);
    when(setAspect.getSystemMetadataVersion()).thenReturn(Optional.of(7L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_VERSION_SET_URN),
            eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(setAspect);
    SearchEntityArray indexed = new SearchEntityArray();
    indexed.add(new SearchEntity().setEntity(TEST_DATASET_URN_3));
    indexed.add(new SearchEntity().setEntity(TEST_DATASET_URN_2));
    indexed.add(new SearchEntity().setEntity(TEST_DATASET_URN));
    when(mockSearchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenReturn(
            new ScrollResult().setEntities(indexed).setMetadata(new SearchResultMetadata()));
    stubMembers(
        Map.of(
            TEST_DATASET_URN_3, linked,
            TEST_DATASET_URN_2, member("AAAAAAAB"),
            TEST_DATASET_URN, member("AAAAAAAA")));
    when(mockEntityService.deleteAspect(
            eq(mockOpContext),
            anyString(),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true)))
        .thenReturn(Optional.empty());

    versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN_3);

    ArgumentCaptor<AspectsBatch> batchCaptor = ArgumentCaptor.forClass(AspectsBatch.class);
    org.mockito.InOrder inOrder = inOrder(mockEntityService);
    inOrder
        .verify(mockEntityService)
        .ingestProposal(eq(mockOpContext), batchCaptor.capture(), eq(false));
    inOrder
        .verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN_3.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    com.linkedin.metadata.aspect.batch.MCPItem setWrite =
        batchCaptor.getValue().getMCPItems().get(0);
    assertEquals(setWrite.getAspect(VersionSetProperties.class).getLatest(), TEST_DATASET_URN_2);
    assertEquals(
        setWrite
            .getHeader(
                com.linkedin.metadata.aspect.validation.ConditionalWriteValidator
                    .HTTP_HEADER_IF_VERSION_MATCH)
            .orElse(null),
        "7");
    verify(mockEntityService, never())
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));

    // The repair run on the resulting delete finds the pointer valid and writes nothing.
    final Urn set = TEST_VERSION_SET_URN;
    final com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture fixture =
        new com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture()
            .stored(
                set,
                new VersionSetProperties()
                    .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
                    .setLatest(TEST_DATASET_URN_2))
            .stored(TEST_DATASET_URN_2, member("AAAAAAAB").setIsLatest(true))
            .stored(TEST_DATASET_URN, member("AAAAAAAA"))
            .indexed(set, TEST_DATASET_URN_3, TEST_DATASET_URN_2, TEST_DATASET_URN);
    assertTrue(
        fixture
            .postCommit(
                List.of(
                    com.linkedin.metadata.entity.versioning.sideeffects.VersionSetFixture.deleteLog(
                        TEST_DATASET_URN_3,
                        VERSION_PROPERTIES_ASPECT_NAME,
                        linked,
                        new com.linkedin.mxe.SystemMetadata())))
            .isEmpty());
  }

  @Test
  public void testUnlinkNonVersionedEntity() throws Exception {

    // Mock no version properties aspect
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(null);

    // Execute
    List<RollbackResult> results =
        versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN);

    // Verify
    assertTrue(results.isEmpty());
    verify(mockEntityService, never()).deleteAspect(any(), any(), any(), any(), anyBoolean());
    verify(mockEntityService, never()).deleteUrn(any(), any());
    verify(mockSearchRetriever, never()).scroll(any(), any(), anyString(), anyInt(), any(), any());
  }

  @Test
  public void testLinkLatestVersionNewVersionSetGlossaryTerm() throws Exception {
    VersionPropertiesInput input =
        new VersionPropertiesInput("KPI v1 initial definition", "v1", 123456789L, "analyst");
    // Mock version set doesn't exist yet
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_GLOSSARY_VERSION_SET_URN, false));

    ArgumentCaptor<MetadataChangeProposal> aspectsCaptor =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    when(mockEntityService.ingestProposal(
            eq(mockOpContext), aspectsCaptor.capture(), any(), eq(false)))
        .thenReturn(null);

    versioningService.linkLatestVersion(
        mockOpContext, TEST_GLOSSARY_VERSION_SET_URN, TEST_GLOSSARY_TERM_V1_URN, input);

    List<MetadataChangeProposal> capturedAspects = aspectsCaptor.getAllValues();
    MetadataChangeProposal versionPropertiesProposal =
        capturedAspects.stream()
            .filter(mcpItem -> VERSION_PROPERTIES_ASPECT_NAME.equals(mcpItem.getAspectName()))
            .collect(Collectors.toList())
            .get(0);
    VersionProperties versionProps =
        GenericRecordUtils.deserializeAspect(
            versionPropertiesProposal.getAspect().getValue(),
            versionPropertiesProposal.getAspect().getContentType(),
            VersionProperties.class);

    assertEquals(versionProps.getSortId(), INITIAL_VERSION_SORT_ID);
    assertEquals(versionProps.getComment(), "KPI v1 initial definition");
    assertEquals(versionProps.getVersionSet(), TEST_GLOSSARY_VERSION_SET_URN);
  }

  @Test
  public void testLinkLatestVersionExistingVersionSetGlossaryTerm() throws Exception {
    VersionPropertiesInput input =
        new VersionPropertiesInput("KPI v2 updated segmentation rule", "v2", 123456789L, "analyst");

    // Mock version set exists with v1 as latest
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_GLOSSARY_VERSION_SET_URN, true));

    VersionSetProperties existingVersionSetProps =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_GLOSSARY_TERM_V1_URN);
    SystemAspect mockVersionSetPropertiesAspect = mock(SystemAspect.class);
    when(mockVersionSetPropertiesAspect.getRecordTemplate()).thenReturn(existingVersionSetProps);
    when(mockVersionSetPropertiesAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class), eq(TEST_GLOSSARY_VERSION_SET_URN), anyString()))
        .thenReturn(mockVersionSetPropertiesAspect);

    // v1 has the initial sort ID
    VersionProperties existingVersionProps =
        new VersionProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setSortId(INITIAL_VERSION_SORT_ID)
            .setVersion(new VersionTag().setVersionTag("v1"))
            .setVersionSet(TEST_GLOSSARY_VERSION_SET_URN);
    SystemAspect mockVersionPropertiesAspect = mock(SystemAspect.class);
    when(mockVersionPropertiesAspect.getRecordTemplate()).thenReturn(existingVersionProps);
    when(mockVersionPropertiesAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class), eq(TEST_GLOSSARY_TERM_V1_URN), anyString()))
        .thenReturn(mockVersionPropertiesAspect);

    ArgumentCaptor<MetadataChangeProposal> aspectsCaptor =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    when(mockEntityService.ingestProposal(
            eq(mockOpContext), aspectsCaptor.capture(), any(), eq(false)))
        .thenReturn(null);

    versioningService.linkLatestVersion(
        mockOpContext, TEST_GLOSSARY_VERSION_SET_URN, TEST_GLOSSARY_TERM_V2_URN, input);

    List<MetadataChangeProposal> capturedAspects = aspectsCaptor.getAllValues();
    MetadataChangeProposal versionPropertiesProposal =
        capturedAspects.stream()
            .filter(mcpItem -> VERSION_PROPERTIES_ASPECT_NAME.equals(mcpItem.getAspectName()))
            .collect(Collectors.toList())
            .get(0);
    VersionProperties versionProps =
        GenericRecordUtils.deserializeAspect(
            versionPropertiesProposal.getAspect().getValue(),
            versionPropertiesProposal.getAspect().getContentType(),
            VersionProperties.class);

    // v2 must have an incremented sort ID and point to the same version set
    assertEquals(versionProps.getSortId(), "AAAAAAAB");
    assertEquals(versionProps.getComment(), "KPI v2 updated segmentation rule");
    assertEquals(versionProps.getVersionSet(), TEST_GLOSSARY_VERSION_SET_URN);
  }

  private void stubVersionedEntity(VersionProperties properties, VersionSetProperties set) {
    SystemAspect propsAspect = mock(SystemAspect.class);
    when(propsAspect.getRecordTemplate()).thenReturn(properties);
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_DATASET_URN),
            eq(VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(propsAspect);
    SystemAspect setAspect = mock(SystemAspect.class);
    when(setAspect.getRecordTemplate()).thenReturn(set);
    when(setAspect.getSystemMetadataVersion()).thenReturn(Optional.of(1L));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class),
            eq(TEST_VERSION_SET_URN),
            eq(VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(setAspect);
  }

  private static VersionProperties versionLabelled(String label) {
    return new VersionProperties()
        .setVersionSet(TEST_VERSION_SET_URN)
        .setVersion(new VersionTag().setVersionTag(label))
        .setSortId(INITIAL_VERSION_SORT_ID);
  }

  @Test
  public void testUnlinkRejectsHeadAndSnapshots() {
    VersionSetProperties setWithHead =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setHead(TEST_DATASET_URN)
            .setLatest(TEST_DATASET_URN);
    stubVersionedEntity(versionLabelled("HEAD"), setWithHead);
    assertThrows(
        IllegalArgumentException.class,
        () ->
            versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN));

    stubVersionedEntity(
        versionLabelled("1").setIsSnapshot(true), setWithHead.setHead(TEST_DATASET_URN_2));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN));
    verifyNoInteractions(mockEntityService);
    // The guard runs before any member lookup.
    verifyNoInteractions(mockSearchRetriever);
  }

  @Test
  public void testUnlinkOfVersionLabelledHeadInASetWithoutAHeadProceeds() {
    stubVersionedEntity(
        versionLabelled("HEAD"),
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
            .setLatest(TEST_DATASET_URN_2));

    versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, TEST_DATASET_URN);

    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_DATASET_URN.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
  }

  // ---------------------------------------------------------------------------
  // Link and unlink follow the shared latest rule, against a stored state and an index.
  // ---------------------------------------------------------------------------

  private static final Urn OTHER_SET = UrnUtils.getUrn("urn:li:versionSet:(other,dataset)");
  private static final Urn HIDDEN_STAGE = UrnUtils.getUrn("urn:li:lifecycleStageType:DRAFT");
  private static final Urn V1 = dataset("v1");
  private static final Urn V2 = dataset("v2");
  private static final Urn V3 = dataset("v3");
  private static final Urn V4 = dataset("v4");
  private static final Urn VX = dataset("vx");

  private static Urn dataset(String name) {
    return UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
  }

  @DataProvider(name = "snapshotting")
  public static Object[][] snapshotting() {
    return new Object[][] {{true}, {false}};
  }

  /** The service with the entitySnapshotting flag as given; link and unlink must not read it. */
  private EntityVersioningServiceImpl service(boolean snapshottingEnabled) {
    return new EntityVersioningServiceImpl(
        mockEntityService,
        mockOpContext,
        mock(VersionSnapshotRules.class),
        new VersionSnapshotLimits(5000, 50000, 200000, 5000, false),
        snapshottingEnabled);
  }

  private static VersionProperties version(String sortId) {
    return version(TEST_VERSION_SET_URN, sortId);
  }

  private static VersionProperties version(Urn set, String sortId) {
    return new VersionProperties()
        .setVersionSet(set)
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setVersion(new VersionTag().setVersionTag(sortId))
        .setSortId(sortId)
        .setIsLatest(false);
  }

  private static VersionSetProperties classicSet(Urn latest) {
    return new VersionSetProperties()
        .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
        .setLatest(latest)
        .setCustomProperties(new StringMap(Map.of("owner", "team-a")));
  }

  private static Status removed() {
    return new Status().setRemoved(true);
  }

  private static Status inHiddenStage() {
    return new Status().setRemoved(false).setLifecycleStage(HIDDEN_STAGE);
  }

  /**
   * Answers every primary-store read from {@code stored} and every scroll of the test set from
   * {@code indexed}, in that order. The index answers only a walk that includes hidden and
   * soft-deleted members; a scroll with default search flags finds nothing.
   *
   * @param setExists what entityExists says of the test set
   * @param setVersion the stored set row's version (If-Version-Match of a set write)
   */
  private void store(
      Map<Urn, List<RecordTemplate>> stored,
      List<Urn> indexed,
      boolean setExists,
      long setVersion) {
    store(stored, indexed, Map.of(), setExists, setVersion);
  }

  /**
   * As {@link #store(Map, List, boolean, long)}; a hit also carries its indexed sortId from {@code
   * indexedSortIds} when the scroll asks for that field, as the index returns it (JSON-encoded).
   */
  private void store(
      Map<Urn, List<RecordTemplate>> stored,
      List<Urn> indexed,
      Map<Urn, String> indexedSortIds,
      boolean setExists,
      long setVersion) {
    final Map<Urn, Map<String, RecordTemplate>> byAspect = new HashMap<>();
    stored.forEach(
        (urn, aspects) -> {
          final Map<String, RecordTemplate> named = new HashMap<>();
          aspects.forEach(a -> named.put(PegasusUtils.getAspectNameFromSchema(a.schema()), a));
          byAspect.put(urn, named);
        });
    byAspect.put(
        HIDDEN_STAGE,
        Map.of(
            "lifecycleStageTypeInfo",
            new LifecycleStageTypeInfo()
                .setName("Draft")
                .setSettings(new LifecycleStageSettings().setHideInSearch(true))));
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_VERSION_SET_URN, setExists));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class), any(Urn.class), anyString()))
        .thenAnswer(
            invocation -> {
              final Urn urn = invocation.getArgument(1);
              final RecordTemplate aspect =
                  byAspect.getOrDefault(urn, Map.of()).get(invocation.getArgument(2));
              if (aspect == null) {
                return null;
              }
              final SystemAspect systemAspect = mock(SystemAspect.class);
              when(systemAspect.getRecordTemplate()).thenReturn(aspect);
              when(systemAspect.getSystemMetadataVersion()).thenReturn(Optional.of(setVersion));
              when(systemAspect.getVersion()).thenReturn(setVersion);
              return systemAspect;
            });
    when(mockAspectRetriever.getLatestAspectObject(
            any(OperationFingerprint.class), any(Urn.class), anyString()))
        .thenAnswer(
            invocation -> {
              final RecordTemplate aspect =
                  byAspect
                      .getOrDefault((Urn) invocation.getArgument(1), Map.of())
                      .get(invocation.getArgument(2));
              return aspect == null ? null : new Aspect(aspect.data());
            });
    when(mockAspectRetriever.getLatestAspectObjects(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              final Set<Urn> urns = invocation.getArgument(1);
              final Set<String> names = invocation.getArgument(2);
              final Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              for (Urn urn : urns) {
                final Map<String, Aspect> aspects = new HashMap<>();
                byAspect
                    .getOrDefault(urn, Map.of())
                    .forEach(
                        (name, aspect) -> {
                          if (names.contains(name)) {
                            aspects.put(name, new Aspect(aspect.data()));
                          }
                        });
                if (!aspects.isEmpty()) {
                  result.put(urn, aspects);
                }
              }
              return result;
            });
    when(mockSearchRetriever.scroll(any(), any(), any(), anyInt(), any(), any()))
        .thenAnswer(
            invocation -> {
              final SearchFlags flags = invocation.getArgument(5);
              final SearchEntityArray hits = new SearchEntityArray();
              if (flags != null
                  && Boolean.TRUE.equals(flags.isIncludeSoftDeleted())
                  && Boolean.TRUE.equals(flags.isIncludeHiddenLifecycleStages())) {
                final boolean fetchesSortId =
                    flags.getFetchExtraFields() != null
                        && flags.getFetchExtraFields().contains(VERSION_SORT_ID_FIELD_NAME);
                for (Urn urn : indexed) {
                  final SearchEntity hit = new SearchEntity().setEntity(urn);
                  if (fetchesSortId && indexedSortIds.containsKey(urn)) {
                    hit.setExtraFields(
                        new StringMap(
                            Map.of(
                                VERSION_SORT_ID_FIELD_NAME,
                                "\"" + indexedSortIds.get(urn) + "\"")));
                  }
                  hits.add(hit);
                }
              }
              return new ScrollResult().setEntities(hits).setMetadata(new SearchResultMetadata());
            });
    when(mockEntityService.deleteAspect(
            any(), anyString(), anyString(), anyMap(), eq(true), eq(true)))
        .thenReturn(Optional.empty());
  }

  /** The single versionSetProperties write unlink made, or null when it made none. */
  private VersionSetProperties setWrite() {
    final ArgumentCaptor<AspectsBatch> batches = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(mockEntityService, atMost(1))
        .ingestProposal(any(OperationContext.class), batches.capture(), anyBoolean());
    if (batches.getAllValues().isEmpty()) {
      return null;
    }
    return batches.getValue().getMCPItems().get(0).getAspect(VersionSetProperties.class);
  }

  private void verifySetKept() {
    verify(mockEntityService, never())
        .deleteAspect(
            any(),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            anyBoolean(),
            anyBoolean());
  }

  /** The sortId the link proposal gave the new version. */
  private String linkedSortId() {
    final ArgumentCaptor<MetadataChangeProposal> proposals =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    verify(mockEntityService).ingestProposal(any(), proposals.capture(), any(), eq(false));
    final MetadataChangeProposal proposal = proposals.getValue();
    assertEquals(proposal.getHeaders().get("If-Version-Match"), "-1");
    return GenericRecordUtils.deserializeAspect(
            proposal.getAspect().getValue(),
            proposal.getAspect().getContentType(),
            VersionProperties.class)
        .getSortId();
  }

  private String link(boolean snapshotting, Urn newVersion) {
    service(snapshotting)
        .linkLatestVersion(
            mockOpContext,
            TEST_VERSION_SET_URN,
            newVersion,
            new VersionPropertiesInput("comment", "label", null, null));
    return linkedSortId();
  }

  // ---- unlink ----

  @Test(dataProvider = "snapshotting")
  public void testUnlinkLatestKeepsSetWhenOnlyHiddenOrSoftDeletedMembersRemain(
      boolean snapshotting) {
    store(
        Map.of(
            V3, List.of(version("AAAAAAAC").setIsLatest(true)),
            V2, List.of(version("AAAAAAAB"), removed()),
            V1, List.of(version("AAAAAAAA"), inHiddenStage()),
            TEST_VERSION_SET_URN, List.of(classicSet(V3))),
        List.of(V3, V2, V1),
        true,
        7L);

    service(snapshotting).unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V3);

    verifySetKept();
    final VersionSetProperties written = setWrite();
    assertNotNull(written, "the set is rewritten, not deleted");
    assertEquals(written.getLatest(), V2, "the highest remaining member, as none is visible");
    assertEquals(written.getCustomProperties().get("owner"), "team-a");
    final ArgumentCaptor<AspectsBatch> batch = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(mockEntityService).ingestProposal(eq(mockOpContext), batch.capture(), eq(false));
    assertEquals(
        batch
            .getValue()
            .getMCPItems()
            .get(0)
            .getHeader(
                com.linkedin.metadata.aspect.validation.ConditionalWriteValidator
                    .HTTP_HEADER_IF_VERSION_MATCH)
            .orElse(null),
        "7");
  }

  @Test(dataProvider = "snapshotting")
  public void testUnlinkLatestSkipsStaleIndexHit(boolean snapshotting) {
    // v2 was soft-deleted a moment ago; the index still lists it.
    store(
        Map.of(
            V3, List.of(version("AAAAAAAC").setIsLatest(true)),
            V2, List.of(version("AAAAAAAB"), removed()),
            V1, List.of(version("AAAAAAAA")),
            TEST_VERSION_SET_URN, List.of(classicSet(V3))),
        List.of(V3, V2, V1),
        true,
        7L);

    service(snapshotting).unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V3);

    assertEquals(setWrite().getLatest(), V1);
    verifySetKept();
  }

  @Test
  public void testUnlinkLatestDropsHitThatLeftTheSet() {
    // v2 moved to another set a moment ago; the index still lists it in this one.
    store(
        Map.of(
            V3, List.of(version("AAAAAAAC").setIsLatest(true)),
            V2, List.of(version(OTHER_SET, "AAAAAAAB")),
            V1, List.of(version("AAAAAAAA")),
            TEST_VERSION_SET_URN, List.of(classicSet(V3))),
        List.of(V3, V2, V1),
        true,
        7L);

    versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V3);

    assertEquals(setWrite().getLatest(), V1);
    verifySetKept();
  }

  @Test
  public void testUnlinkLatestFindsSiblingWithEqualSortId() {
    store(
        Map.of(
            V3, List.of(version("AAAAAAAC").setIsLatest(true)),
            V4, List.of(version("AAAAAAAC")),
            TEST_VERSION_SET_URN, List.of(classicSet(V3))),
        List.of(V4, V3),
        true,
        7L);

    versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V3);

    assertEquals(setWrite().getLatest(), V4);
    verifySetKept();
  }

  @Test
  public void testUnlinkDoesNotDeleteSetWhenIndexLagsButPointerIsAnotherMember() {
    // v1 is unlinked before the index has caught up with anything; v2 is the stored latest.
    store(
        Map.of(
            V1, List.of(version("AAAAAAAA")),
            V2, List.of(version("AAAAAAAB").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(),
        true,
        7L);

    versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V1);

    verifySetKept();
    assertNull(setWrite());
  }

  @Test
  public void testUnlinkLastMemberDeletesSet() {
    store(
        Map.of(
            V3, List.of(version("AAAAAAAC").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V3))),
        List.of(V3),
        true,
        7L);

    versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V3);

    verify(mockEntityService, times(1))
        .deleteAspect(
            eq(mockOpContext),
            eq(TEST_VERSION_SET_URN.toString()),
            eq(VERSION_SET_KEY_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    assertNull(setWrite());
  }

  @Test(dataProvider = "snapshotting")
  public void testUnlinkNonLatestDoesNotTouchPointer(boolean snapshotting) {
    // The stored latest names vX, which was hard-deleted; unlinking v1 still leaves the set alone.
    store(
        Map.of(
            V1, List.of(version("AAAAAAAA")),
            V2, List.of(version("AAAAAAAB")),
            TEST_VERSION_SET_URN, List.of(classicSet(VX))),
        List.of(VX, V2, V1),
        true,
        7L);

    service(snapshotting).unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V1);

    assertNull(setWrite(), "a non-latest unlink never writes the set");
    verify(mockEntityService)
        .deleteAspect(
            eq(mockOpContext),
            eq(V1.toString()),
            eq(VERSION_PROPERTIES_ASPECT_NAME),
            anyMap(),
            eq(true),
            eq(true));
    verify(mockEntityService, times(1))
        .deleteAspect(any(), anyString(), anyString(), anyMap(), anyBoolean(), anyBoolean());
  }

  @Test
  public void testUnlinkSetWriteIsTheUnlinksNamedWriteAndCarriesIfVersionMatch() {
    store(
        Map.of(
            V2, List.of(version("AAAAAAAB").setIsLatest(true)),
            V1, List.of(version("AAAAAAAA")),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(V2, V1),
        true,
        7L);

    versioningService.unlinkVersion(mockOpContext, TEST_VERSION_SET_URN, V2);

    final ArgumentCaptor<OperationContext> context =
        ArgumentCaptor.forClass(OperationContext.class);
    final ArgumentCaptor<AspectsBatch> batch = ArgumentCaptor.forClass(AspectsBatch.class);
    verify(mockEntityService).ingestProposal(context.capture(), batch.capture(), eq(false));
    // It moves latest off a version that is still visible until its delete, which the latest
    // guard refuses to callers; the unlink decides the new latest by the rule itself.
    assertEquals(
        VersionSnapshotWriters.exemptWriter(context.getValue()),
        EntityVersioningServiceImpl.UNLINK_WRITER_NAME);
    assertEquals(
        batch
            .getValue()
            .getMCPItems()
            .get(0)
            .getHeader(
                com.linkedin.metadata.aspect.validation.ConditionalWriteValidator
                    .HTTP_HEADER_IF_VERSION_MATCH)
            .orElse(null),
        "7");
  }

  // ---- link ----

  @Test(dataProvider = "snapshotting")
  public void testLinkAfterLatestHardDeleted(boolean snapshotting) {
    // v3 was hard-deleted; the set still names it and the index still lists it.
    store(
        Map.of(
            V2, List.of(version("AAAAAAAB")),
            TEST_VERSION_SET_URN, List.of(classicSet(V3))),
        List.of(V3, V2),
        true,
        7L);

    assertEquals(link(snapshotting, V4), "AAAAAAAC");
  }

  @Test(dataProvider = "snapshotting")
  public void testLinkSkipsSortIdOfHardDeletedLatestTheIndexStillLists(boolean snapshotting) {
    // v2 (latest) was just hard-deleted: storage no longer has it, but the index still lists it
    // with its sortId, so the duplicate check would refuse AAAAAAAC.
    store(
        Map.of(
            V1, List.of(version("AAAAAAAB")),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(V2, V1),
        Map.of(V2, "AAAAAAAC", V1, "AAAAAAAB"),
        true,
        7L);

    assertEquals(link(snapshotting, V3), "AAAAAAAD");
  }

  @Test
  public void testLinkIgnoresNonGeneratedSortIdTheIndexStillLists() {
    // A gone member indexed with a client sortId sorts first in the index; it sets no floor.
    store(
        Map.of(
            V1, List.of(version("AAAAAAAB").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V1))),
        List.of(VX, V1),
        Map.of(VX, "beta", V1, "AAAAAAAB"),
        true,
        7L);

    assertEquals(link(true, V3), "AAAAAAAC");
  }

  @Test
  public void testLinkUsesStoredSortIdWhenTheIndexedOneLags() {
    // v1's sortId was raised in storage; the index still shows the old one.
    store(
        Map.of(
            V1, List.of(version("AAAAAAAE").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V1))),
        List.of(V1),
        Map.of(V1, "AAAAAAAB"),
        true,
        7L);

    assertEquals(link(true, V2), "AAAAAAAF");
  }

  @Test
  public void testLinkWhenSetKeyExistsButPropertiesMissing() {
    store(Map.of(V1, List.of(version("AAAAAAAA"))), List.of(V1), true, 7L);

    assertEquals(link(true, V2), "AAAAAAAB");
  }

  @Test(dataProvider = "snapshotting")
  public void testLinkTakesSortIdAboveSoftDeletedMemberAboveLatest(boolean snapshotting) {
    store(
        Map.of(
            V2, List.of(version("AAAAAAAB").setIsLatest(true)),
            V3, List.of(version("AAAAAAAC"), removed()),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(V3, V2),
        true,
        7L);

    assertEquals(link(snapshotting, V4), "AAAAAAAD");
  }

  @Test
  public void testLinkTakesSortIdAboveHiddenDraftAboveLatest() {
    store(
        Map.of(
            V2, List.of(version("AAAAAAAB").setIsLatest(true)),
            V3, List.of(version("AAAAAAAC"), inHiddenStage()),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(V3, V2),
        true,
        7L);

    assertEquals(link(true, V4), "AAAAAAAD");
  }

  @Test
  public void testLinkTakesSortIdAboveStoredLatestWhenIndexLags() {
    store(
        Map.of(
            V1, List.of(version("AAAAAAAA").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V1))),
        List.of(),
        true,
        7L);

    assertEquals(link(true, V2), "AAAAAAAB");
  }

  @Test
  public void testLinkIgnoresNonConformingSortIds() {
    // An ingested version with a sortId outside the 8-letter form sorts first in the index.
    store(
        Map.of(
            V1, List.of(version("beta"), removed()),
            V2, List.of(version("AAAAAAAB").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(V1, V2),
        true,
        7L);

    assertEquals(link(true, V3), "AAAAAAAC");
  }

  @Test(dataProvider = "snapshotting")
  public void testLinkRefusedWhenLatestSortIdIsNotGeneratedAndSortsAbove(boolean snapshotting) {
    // The visible latest was ingested with a sortId no generated id can sort above.
    store(
        Map.of(
            V1, List.of(version("AAAAAAAB")),
            V2, List.of(version("beta").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(V2, V1),
        true,
        7L);

    final IllegalArgumentException error =
        expectThrows(
            IllegalArgumentException.class,
            () ->
                service(snapshotting)
                    .linkLatestVersion(
                        mockOpContext,
                        TEST_VERSION_SET_URN,
                        V3,
                        new VersionPropertiesInput("comment", "label", null, null)));
    assertTrue(error.getMessage().contains("beta"), error.getMessage());
    verify(mockEntityService, never()).ingestProposal(any(), any(), any(), anyBoolean());
  }

  @Test
  public void testLinkAboveNonGeneratedLatestThatSortsBelow() {
    // "1.0" sorts below every generated id, so the new version still lands on top.
    store(
        Map.of(
            V1, List.of(version("AAAAAAAB"), removed()),
            V2, List.of(version("1.0").setIsLatest(true)),
            TEST_VERSION_SET_URN, List.of(classicSet(V2))),
        List.of(V1, V2),
        true,
        7L);

    assertEquals(link(true, V3), "AAAAAAAC");
  }

  @Test(dataProvider = "snapshotting")
  public void testLinkIntoDeletedSetStillSortsAboveOrphanedMembers(boolean snapshotting) {
    // The set was deleted while v1 still names it.
    store(Map.of(V1, List.of(version("AAAAAAAA"))), List.of(V1), false, 7L);

    assertEquals(link(snapshotting, V2), "AAAAAAAB");
  }
}
