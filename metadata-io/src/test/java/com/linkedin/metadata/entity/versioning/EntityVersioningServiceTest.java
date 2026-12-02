package com.linkedin.metadata.entity.versioning;

import static com.linkedin.metadata.Constants.INITIAL_VERSION_SORT_ID;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.context.OperationFingerprint;
import com.linkedin.common.FabricType;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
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
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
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
    when(mockSearchRetriever.scroll(any(), any(), any(), eq(2), any(), any()))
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
    when(mockSearchRetriever.scroll(any(), any(), any(), eq(2), any(), any()))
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
    verify(mockEntityService).ingestProposal(eq(mockOpContext), batchCaptor.capture(), eq(false));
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
    when(mockSearchRetriever.scroll(any(), any(), any(), eq(2), any(), any()))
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
    when(mockSearchRetriever.scroll(any(), any(), any(), eq(2), any(), any()))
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
    when(mockSearchRetriever.scroll(any(), any(), any(), eq(2), any(), any()))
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

  @Test
  public void testLinkAcceptsLabelHeadInASetWithoutAHead() throws Exception {
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_VERSION_SET_URN, false));
    when(mockEntityService.ingestProposal(eq(mockOpContext), any(), any(), eq(false)))
        .thenReturn(null);

    versioningService.linkLatestVersion(
        mockOpContext,
        TEST_VERSION_SET_URN,
        TEST_DATASET_URN,
        new VersionPropertiesInput("comment", "HEAD", 123456789L, "me"));

    verify(mockEntityService, atLeastOnce()).ingestProposal(any(), any(), any(), anyBoolean());
  }

  @Test
  public void testLinkRejectsSetThatHasAHead() throws Exception {
    when(mockAspectRetriever.entityExists(any(OperationFingerprint.class), anySet()))
        .thenReturn(Map.of(TEST_VERSION_SET_URN, true));
    SystemAspect setAspect = mock(SystemAspect.class);
    when(setAspect.getRecordTemplate())
        .thenReturn(
            new VersionSetProperties()
                .setVersioningScheme(VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB)
                .setHead(TEST_DATASET_URN_2)
                .setLatest(TEST_DATASET_URN_2));
    when(mockAspectRetriever.getLatestSystemAspect(
            any(OperationFingerprint.class), eq(TEST_VERSION_SET_URN), anyString()))
        .thenReturn(setAspect);

    assertThrows(
        IllegalArgumentException.class,
        () ->
            versioningService.linkLatestVersion(
                mockOpContext,
                TEST_VERSION_SET_URN,
                TEST_DATASET_URN,
                new VersionPropertiesInput("comment", "manual", 123456789L, "me")));
    verifyNoInteractions(mockEntityService);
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
}
