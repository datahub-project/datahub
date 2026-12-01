package com.linkedin.metadata.dataproducts.sideeffects;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCTS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_KEY_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.IF_ENTITY_EXISTS_HEADER_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductAssociationArray;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.dataproduct.DataProducts;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.aspect.patch.template.dataproduct.DataProductsTemplate;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.versioning.snapshot.SnapshotMarkerTestContexts;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCL;
import io.datahubproject.metadata.context.RetrieverContext;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DataProductAssetsSideEffectTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();

  private static final Urn PRODUCT_URN = UrnUtils.getUrn("urn:li:dataProduct:ads");
  private static final Urn DATASET_1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)");
  private static final Urn DATASET_2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)");

  private static final AspectPluginConfig CONFIG =
      AspectPluginConfig.builder()
          .className(DataProductAssetsSideEffect.class.getName())
          .enabled(true)
          .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "RESTATE", "DELETE"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(DATA_PRODUCT_ENTITY_NAME)
                      .aspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                      .build()))
          .build();

  private CachingAspectRetriever mockAspectRetriever;
  private RetrieverContext retrieverContext;
  private OperationFingerprint fingerprint = SnapshotMarkerTestContexts.withSnapshotDatasets();

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setup() {
    fingerprint = SnapshotMarkerTestContexts.withSnapshotDatasets();
    mockAspectRetriever = mock(CachingAspectRetriever.class);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(mockAspectRetriever.getLatestAspectObjects(any(), any(), any())).thenReturn(Map.of());
    SearchRetriever searchRetriever = mock(SearchRetriever.class);
    ScrollResult emptyScroll = new ScrollResult();
    emptyScroll.setEntities(new SearchEntityArray());
    emptyScroll.setNumEntities(0);
    when(searchRetriever.scroll(any(), any(), any(), any(), any(), any())).thenReturn(emptyScroll);
    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(searchRetriever)
            .cachingAspectRetriever(mockAspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();
  }

  private static DataProductProperties propsWith(boolean outputPort, Urn... assets) {
    DataProductProperties props = new DataProductProperties();
    DataProductAssociationArray associations = new DataProductAssociationArray();
    for (Urn asset : assets) {
      DataProductAssociation association = new DataProductAssociation();
      association.setDestinationUrn(asset);
      association.setOutputPort(outputPort);
      associations.add(association);
    }
    props.setAssets(associations);
    return props;
  }

  private static DataProductProperties propsWith(Urn... assets) {
    return propsWith(false, assets);
  }

  private ChangeItemImpl changeItem(
      DataProductProperties current, ChangeType changeType, SystemMetadata systemMetadata) {
    return ChangeItemImpl.builder()
        .urn(PRODUCT_URN)
        .aspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
        .changeType(changeType)
        .entitySpec(TEST_REGISTRY.getEntitySpec(DATA_PRODUCT_ENTITY_NAME))
        .aspectSpec(
            TEST_REGISTRY
                .getEntitySpec(DATA_PRODUCT_ENTITY_NAME)
                .getAspectSpec(DATA_PRODUCT_PROPERTIES_ASPECT_NAME))
        .recordTemplate(current)
        .systemMetadata(systemMetadata)
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .build(mockAspectRetriever);
  }

  private ChangeItemImpl changeItem(DataProductProperties current, ChangeType changeType) {
    return changeItem(current, changeType, null);
  }

  private List<MCPItem> run(ChangeItemImpl change, DataProductProperties previous) {
    DataProductAssetsSideEffect test = new DataProductAssetsSideEffect();
    test.setConfig(CONFIG);
    return test.postMCPSideEffect(
            fingerprint,
            List.of(
                MCLItemImpl.builder()
                    .build(change, previous, null, retrieverContext.getAspectRetriever())),
            retrieverContext)
        .toList();
  }

  private PatchItemImpl expectedAssetPatch(
      Urn assetUrn, PatchOperationType operation, boolean outputPort, ChangeItemImpl source) {
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp(operation.getValue());
    patchOp.setPath(
        String.format("/%s/%s", DataProductsTemplate.DATA_PRODUCTS_FIELD_NAME, PRODUCT_URN));
    if (operation == PatchOperationType.ADD) {
      Map<String, Object> value = new HashMap<>();
      value.put(DataProductsTemplate.KEY_FIELD_NAME, PRODUCT_URN.toString());
      value.put("outputPort", outputPort);
      patchOp.setValue(value);
    }
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(assetUrn)
            .aspectName(DATA_PRODUCTS_ASPECT_NAME)
            .patch(GenericJsonPatch.builder().patch(List.of(patchOp)).build().getJsonPatch())
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(DATA_PRODUCTS_ASPECT_NAME))
            .auditStamp(source.getAuditStamp())
            .systemMetadata(source.getSystemMetadata())
            .build(mockAspectRetriever.getEntityRegistry());
    if (operation != PatchOperationType.REMOVE) {
      return patchItem;
    }
    // REMOVE patches are rebuilt from a proposal that carries If-Entity-Exists.
    MetadataChangeProposal mcp = patchItem.getMetadataChangeProposal();
    mcp.setHeaders(new StringMap(Map.of(IF_ENTITY_EXISTS_HEADER_NAME, "true")));
    return PatchItemImpl.builder()
        .build(mcp, source.getAuditStamp(), mockAspectRetriever.getEntityRegistry());
  }

  @Test
  public void testAddedAssetGetsAddPatch() {
    ChangeItemImpl change = changeItem(propsWith(DATASET_1, DATASET_2), ChangeType.UPSERT);
    List<MCPItem> output = run(change, propsWith(DATASET_1));

    assertEquals(output.size(), 1, "Expected one ADD patch for the newly-added asset: " + output);
    assertEquals(output.get(0).getUrn(), DATASET_2);
    assertEquals(output.get(0).getAspectName(), DATA_PRODUCTS_ASPECT_NAME);
    assertEquals(
        output.get(0), expectedAssetPatch(DATASET_2, PatchOperationType.ADD, false, change));
  }

  @Test
  public void testSnapshotAssetGetsNoPatch() {
    Urn snapshot =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_schema.events"
                + VersionSnapshotMarker.URN_SEPARATOR
                + "v1,PROD)");
    SystemAspect snapshotKey = mock(SystemAspect.class);
    when(snapshotKey.getSystemMetadata())
        .thenReturn(
            new SystemMetadata()
                .setProperties(
                    new StringMap(
                        Map.of(VersionSnapshotMarker.SYSTEM_METADATA_KEY, DATASET_1.toString()))));
    when(mockAspectRetriever.getLatestSystemAspect(any(), eq(snapshot), any()))
        .thenReturn(snapshotKey);

    ChangeItemImpl change = changeItem(propsWith(DATASET_1, snapshot), ChangeType.UPSERT);
    List<MCPItem> output = run(change, propsWith());

    assertEquals(output.size(), 1, "Expected an ADD patch for the live asset only: " + output);
    assertEquals(
        output.get(0), expectedAssetPatch(DATASET_1, PatchOperationType.ADD, false, change));
  }

  @Test
  public void testAssetOfUnknownEntityTypeIsSkipped() {
    // After a version rollback a data product can list an asset of an entity type only a newer
    // build knows; the known assets are still synced.
    Urn unknownTypeAsset = UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc");
    ChangeItemImpl change = changeItem(propsWith(), ChangeType.UPSERT);
    List<MCPItem> output = run(change, propsWith(DATASET_1, unknownTypeAsset));

    assertEquals(output.size(), 1, "Expected a REMOVE patch for the known asset only: " + output);
    assertEquals(
        output.get(0), expectedAssetPatch(DATASET_1, PatchOperationType.REMOVE, false, change));
  }

  @Test
  public void testRemovedAssetGetsRemovePatch() {
    ChangeItemImpl change = changeItem(propsWith(DATASET_1), ChangeType.UPSERT);
    List<MCPItem> output = run(change, propsWith(DATASET_1, DATASET_2));

    assertEquals(output.size(), 1, "Expected one REMOVE patch for the dropped asset: " + output);
    assertEquals(output.get(0).getUrn(), DATASET_2);
    assertEquals(
        output.get(0), expectedAssetPatch(DATASET_2, PatchOperationType.REMOVE, false, change));
  }

  @Test
  public void testOnlyRemovePatchesRequireExistingEntity() {
    ChangeItemImpl change = changeItem(propsWith(DATASET_1), ChangeType.UPSERT);
    List<MCPItem> output = run(change, propsWith(DATASET_2));

    assertEquals(output.size(), 2, "Expected an ADD and a REMOVE patch: " + output);
    MCPItem add = output.stream().filter(i -> DATASET_1.equals(i.getUrn())).findFirst().get();
    MCPItem remove = output.stream().filter(i -> DATASET_2.equals(i.getUrn())).findFirst().get();
    // A REMOVE applied after the asset was hard-deleted must not re-create it.
    assertEquals(remove.getHeader(IF_ENTITY_EXISTS_HEADER_NAME), Optional.of("true"));
    assertEquals(add.getHeader(IF_ENTITY_EXISTS_HEADER_NAME), Optional.empty());
  }

  @Test
  public void testCreateTreatsAllAssetsAsAdded() {
    ChangeItemImpl change = changeItem(propsWith(true, DATASET_1), ChangeType.CREATE);
    List<MCPItem> output = run(change, null);

    assertEquals(output.size(), 1, "Expected all assets treated as added on create: " + output);
    assertEquals(output.get(0).getUrn(), DATASET_1);
    assertEquals(
        output.get(0), expectedAssetPatch(DATASET_1, PatchOperationType.ADD, true, change));
  }

  @Test
  public void testNoChangeYieldsNoPatches() {
    ChangeItemImpl change = changeItem(propsWith(DATASET_1, DATASET_2), ChangeType.UPSERT);
    List<MCPItem> output = run(change, propsWith(DATASET_1, DATASET_2));

    assertEquals(output.size(), 0, "Expected no patches when membership is unchanged: " + output);
  }

  @Test
  public void testSystemUpdateForcesFullAdd() {
    SystemMetadata systemMetadata = new SystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);
    systemMetadata.setProperties(properties);

    ChangeItemImpl change =
        changeItem(propsWith(DATASET_1, DATASET_2), ChangeType.UPSERT, systemMetadata);
    List<MCPItem> output = run(change, propsWith(DATASET_1, DATASET_2));

    assertEquals(
        output.size(),
        2,
        "System-update UPSERT should re-ADD all current members even when unchanged: " + output);
  }

  @Test
  public void testSystemUpdateDoesNotPatchSnapshotsFoundByTheAllVersionsScan() {
    final Urn snapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted~1,PROD)");
    fingerprint = SnapshotMarkerTestContexts.withSnapshotDatasets(snapshot);
    SearchRetriever mockSearchRetriever = mock(SearchRetriever.class);
    ScrollResult scrollResult = new ScrollResult();
    SearchEntityArray searchEntities = new SearchEntityArray();
    for (Urn urn : List.of(DATASET_2, snapshot)) {
      SearchEntity hit = new SearchEntity();
      hit.setEntity(urn);
      searchEntities.add(hit);
    }
    scrollResult.setEntities(searchEntities);
    scrollResult.setNumEntities(2);
    scrollResult.setPageSize(2);
    when(mockSearchRetriever.scroll(any(), any(), any(), any(), any(), any()))
        .thenReturn(scrollResult);
    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mockSearchRetriever)
            .cachingAspectRetriever(mockAspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();

    SystemMetadata systemMetadata = new SystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);
    systemMetadata.setProperties(properties);
    ChangeItemImpl change = changeItem(propsWith(DATASET_1), ChangeType.UPSERT, systemMetadata);

    List<MCPItem> output = run(change, propsWith(DATASET_1));

    assertTrue(output.stream().anyMatch(item -> DATASET_2.equals(item.getUrn())), "" + output);
    assertTrue(output.stream().noneMatch(item -> snapshot.equals(item.getUrn())), "" + output);
  }

  @Test
  public void testSystemUpdateRemovesStaleMirrors() {
    SearchRetriever mockSearchRetriever = mock(SearchRetriever.class);
    ScrollResult scrollResult = new ScrollResult();
    SearchEntityArray searchEntities = new SearchEntityArray();
    SearchEntity staleHit = new SearchEntity();
    staleHit.setEntity(DATASET_2);
    searchEntities.add(staleHit);
    scrollResult.setEntities(searchEntities);
    scrollResult.setNumEntities(1);
    scrollResult.setPageSize(1);
    when(mockSearchRetriever.scroll(any(), any(), any(), any(), any(), any()))
        .thenReturn(scrollResult);

    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mockSearchRetriever)
            .cachingAspectRetriever(mockAspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();

    SystemMetadata systemMetadata = new SystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);
    systemMetadata.setProperties(properties);

    ChangeItemImpl change = changeItem(propsWith(DATASET_1), ChangeType.UPSERT, systemMetadata);
    List<MCPItem> output = run(change, propsWith(DATASET_1));

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(mockSearchRetriever).scroll(any(), filterCaptor.capture(), any(), any(), any(), any());
    Filter filter = filterCaptor.getValue();
    assertNotNull(filter);
    assertNotNull(filter.getOr());
    assertEquals(filter.getOr().size(), 1);
    List<Criterion> andCriteria = filter.getOr().get(0).getAnd();
    assertNotNull(andCriteria);
    assertEquals(andCriteria.size(), 1);
    assertEquals(andCriteria.get(0).getField(), "dataProduct");
    assertEquals(andCriteria.get(0).getValues().size(), 1);
    assertEquals(andCriteria.get(0).getValues().get(0), PRODUCT_URN.toString());

    assertEquals(
        output.size(),
        2,
        "System-update should ADD current members and REMOVE stale search hits: " + output);
    assertTrue(
        output.stream()
            .anyMatch(
                item ->
                    DATASET_1.equals(item.getUrn())
                        && expectedAssetPatch(DATASET_1, PatchOperationType.ADD, false, change)
                            .equals(item)));
    assertTrue(
        output.stream()
            .anyMatch(
                item ->
                    DATASET_2.equals(item.getUrn())
                        && expectedAssetPatch(DATASET_2, PatchOperationType.REMOVE, false, change)
                            .equals(item)));
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testSystemUpdateFailsWhenStaleMirrorScrollFails() {
    SearchRetriever mockSearchRetriever = mock(SearchRetriever.class);
    when(mockSearchRetriever.scroll(any(), any(), any(), any(), any(), any()))
        .thenThrow(new RuntimeException("search unavailable"));

    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mockSearchRetriever)
            .cachingAspectRetriever(mockAspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();

    SystemMetadata systemMetadata = new SystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);
    systemMetadata.setProperties(properties);

    ChangeItemImpl change =
        changeItem(propsWith(DATASET_1, DATASET_2), ChangeType.UPSERT, systemMetadata);
    // A scroll failure must fail the batch so resync does not advance LAST_URN.
    run(change, propsWith(DATASET_1, DATASET_2));
  }

  @Test
  public void testDeleteScrubsPreviousAssets() {
    DataProductAssetsSideEffect test = new DataProductAssetsSideEffect();
    test.setConfig(CONFIG);

    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setEntityUrn(PRODUCT_URN);
    mcl.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    mcl.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    mcl.setChangeType(ChangeType.DELETE);
    mcl.setSystemMetadata(new SystemMetadata());

    List<MCPItem> output =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(PRODUCT_URN)
                        .entitySpec(TEST_REGISTRY.getEntitySpec(DATA_PRODUCT_ENTITY_NAME))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec(DATA_PRODUCT_ENTITY_NAME)
                                .getAspectSpec(DATA_PRODUCT_PROPERTIES_ASPECT_NAME))
                        .previousRecordTemplate(propsWith(DATASET_1, DATASET_2))
                        .metadataChangeLog(mcl)
                        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                        .build()),
                retrieverContext)
            .toList();

    assertEquals(output.size(), 2, "DELETE should REMOVE membership from previous assets");
    assertTrue(output.stream().anyMatch(item -> DATASET_1.equals(item.getUrn())));
    assertTrue(output.stream().anyMatch(item -> DATASET_2.equals(item.getUrn())));
    assertTrue(
        output.stream()
            .allMatch(
                item -> item.getHeader(IF_ENTITY_EXISTS_HEADER_NAME).equals(Optional.of("true"))));
  }

  @Test
  public void testCreateEmitsAllMembersWithoutTruncation() {
    ChangeItemImpl change = changeItem(propsWith(datasetUrns(10)), ChangeType.CREATE);
    DataProductAssetsSideEffect test = new DataProductAssetsSideEffect();
    test.setConfig(CONFIG);
    test.setMaxFanoutPerCommit(3);

    List<MCPItem> output =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(change, null, null, retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(output.size(), 10, "All unsynced members should be mirrored in one pass");
    assertEquals(output.get(0).getUrn(), datasetUrn(0));
    assertEquals(output.get(9).getUrn(), datasetUrn(9));
  }

  @Test
  public void testFanoutSkipsAlreadySyncedOnReprocess() {
    Set<Urn> alreadySynced = Set.of(datasetUrn(0), datasetUrn(1), datasetUrn(2));
    when(mockAspectRetriever.getLatestAspectObjects(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              Map<Urn, Map<String, Aspect>> existing = new HashMap<>();
              for (Urn urn : urns) {
                if (alreadySynced.contains(urn)) {
                  existing.put(urn, Map.of(DATA_PRODUCTS_ASPECT_NAME, mirroredAspect()));
                }
              }
              return existing;
            });

    ChangeItemImpl change = changeItem(propsWith(datasetUrns(10)), ChangeType.CREATE);
    DataProductAssetsSideEffect test = new DataProductAssetsSideEffect();
    test.setConfig(CONFIG);
    test.setMaxFanoutPerCommit(3);

    List<MCPItem> output =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(change, null, null, retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(
        output.size(), 7, "Should emit all unsynced members, not cap at batch size: " + output);
    assertEquals(output.get(0).getUrn(), datasetUrn(3));
    assertEquals(output.get(6).getUrn(), datasetUrn(9));
  }

  @Test
  public void testKeyDeleteSkippedWhenCompanionPropertiesDeleteInBatch() {
    DataProductAssetsSideEffect test = new DataProductAssetsSideEffect();
    test.setConfig(CONFIG);

    MetadataChangeLog propertiesMcl = new MetadataChangeLog();
    propertiesMcl.setEntityUrn(PRODUCT_URN);
    propertiesMcl.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    propertiesMcl.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    propertiesMcl.setChangeType(ChangeType.DELETE);
    propertiesMcl.setSystemMetadata(new SystemMetadata());

    MetadataChangeLog keyMcl = new MetadataChangeLog();
    keyMcl.setEntityUrn(PRODUCT_URN);
    keyMcl.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    keyMcl.setAspectName(DATA_PRODUCT_KEY_ASPECT_NAME);
    keyMcl.setChangeType(ChangeType.DELETE);
    keyMcl.setSystemMetadata(new SystemMetadata());

    List<MCPItem> output =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(PRODUCT_URN)
                        .entitySpec(TEST_REGISTRY.getEntitySpec(DATA_PRODUCT_ENTITY_NAME))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec(DATA_PRODUCT_ENTITY_NAME)
                                .getAspectSpec(DATA_PRODUCT_PROPERTIES_ASPECT_NAME))
                        .previousRecordTemplate(propsWith(DATASET_1, DATASET_2))
                        .metadataChangeLog(propertiesMcl)
                        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                        .build(),
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(PRODUCT_URN)
                        .entitySpec(TEST_REGISTRY.getEntitySpec(DATA_PRODUCT_ENTITY_NAME))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec(DATA_PRODUCT_ENTITY_NAME)
                                .getAspectSpec(DATA_PRODUCT_KEY_ASPECT_NAME))
                        .previousRecordTemplate(propsWith(DATASET_1))
                        .metadataChangeLog(keyMcl)
                        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                        .build()),
                retrieverContext)
            .toList();

    assertEquals(output.size(), 2, "Companion properties DELETE should scrub once only");
    assertTrue(output.stream().anyMatch(item -> DATASET_1.equals(item.getUrn())));
    assertTrue(output.stream().anyMatch(item -> DATASET_2.equals(item.getUrn())));
  }

  @Test
  public void testDeleteDoesNotTruncateFanout() {
    DataProductAssetsSideEffect test = new DataProductAssetsSideEffect();
    test.setConfig(CONFIG);
    test.setMaxFanoutPerCommit(3);

    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setEntityUrn(PRODUCT_URN);
    mcl.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    mcl.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    mcl.setChangeType(ChangeType.DELETE);
    mcl.setSystemMetadata(new SystemMetadata());

    List<MCPItem> output =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(PRODUCT_URN)
                        .entitySpec(TEST_REGISTRY.getEntitySpec(DATA_PRODUCT_ENTITY_NAME))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec(DATA_PRODUCT_ENTITY_NAME)
                                .getAspectSpec(DATA_PRODUCT_PROPERTIES_ASPECT_NAME))
                        .previousRecordTemplate(propsWith(datasetUrns(10)))
                        .metadataChangeLog(mcl)
                        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                        .build()),
                retrieverContext)
            .toList();

    assertEquals(output.size(), 10, "DELETE REMOVE patches must not be fan-out capped");
  }

  private static Urn datasetUrn(int index) {
    return UrnUtils.getUrn(
        String.format("urn:li:dataset:(urn:li:dataPlatform:hive,table_%d,PROD)", index));
  }

  private static Urn[] datasetUrns(int count) {
    Urn[] urns = new Urn[count];
    for (int i = 0; i < count; i++) {
      urns[i] = datasetUrn(i);
    }
    return urns;
  }

  @Test
  public void testRestateEmitsAddForEveryUnmirroredMember() {
    List<MCPItem> output =
        runRestate(propsWith(DATASET_1, DATASET_2), propsWith(DATASET_1, DATASET_2));

    assertEquals(
        output.size(),
        2,
        "RESTATE should ADD every unmirrored member even when the parent payload is unchanged: "
            + output);
    assertTrue(output.stream().anyMatch(item -> DATASET_1.equals(item.getUrn())));
    assertTrue(output.stream().anyMatch(item -> DATASET_2.equals(item.getUrn())));
  }

  @Test
  public void testRestateEmitsAddForSingleAsset() {
    List<MCPItem> output = runRestate(propsWith(DATASET_1), propsWith(DATASET_1));

    assertEquals(output.size(), 1, "RESTATE must backfill a 1-asset Data Product: " + output);
    assertEquals(output.get(0).getUrn(), DATASET_1);
    assertEquals(output.get(0).getAspectName(), DATA_PRODUCTS_ASPECT_NAME);
  }

  @Test
  public void testRestateEmitsNothingForZeroAssets() {
    List<MCPItem> output = runRestate(propsWith(), propsWith());

    assertEquals(
        output.size(), 0, "RESTATE of an empty assets list should emit nothing: " + output);
  }

  private List<MCPItem> runRestate(DataProductProperties current, DataProductProperties previous) {
    DataProductAssetsSideEffect test = new DataProductAssetsSideEffect();
    test.setConfig(CONFIG);

    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setEntityUrn(PRODUCT_URN);
    mcl.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    mcl.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    mcl.setChangeType(ChangeType.RESTATE);
    mcl.setSystemMetadata(new SystemMetadata());

    return test.postMCPSideEffect(
            OperationFingerprint.EMPTY,
            List.of(
                TestMCL.builder()
                    .changeType(ChangeType.RESTATE)
                    .urn(PRODUCT_URN)
                    .entitySpec(TEST_REGISTRY.getEntitySpec(DATA_PRODUCT_ENTITY_NAME))
                    .aspectSpec(
                        TEST_REGISTRY
                            .getEntitySpec(DATA_PRODUCT_ENTITY_NAME)
                            .getAspectSpec(DATA_PRODUCT_PROPERTIES_ASPECT_NAME))
                    .recordTemplate(current)
                    .previousRecordTemplate(previous)
                    .metadataChangeLog(mcl)
                    .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                    .build()),
            retrieverContext)
        .toList();
  }

  private static Aspect mirroredAspect() {
    DataProductAssociation association = new DataProductAssociation();
    association.setDestinationUrn(PRODUCT_URN);
    association.setOutputPort(false);
    DataProductAssociationArray associations = new DataProductAssociationArray();
    associations.add(association);
    DataProducts dataProducts = new DataProducts();
    dataProducts.setDataProducts(associations);
    return new Aspect(dataProducts.data());
  }
}
