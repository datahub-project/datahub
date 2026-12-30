package com.linkedin.metadata.schemafields.sideeffects;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DOMAINS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ALIASES_ASPECT;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_KEY_ASPECT;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.domain.Domains;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.hooks.DomainsSyncMutationHook;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.DeleteItemImpl;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.schema.ForeignKeyConstraintArray;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import com.linkedin.schemafield.SchemaFieldAliases;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.metadata.context.RetrieverContext;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SchemaFieldSideEffectTest {
  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();
  private static final List<ChangeType> SUPPORTED_CHANGE_TYPES =
      List.of(
          ChangeType.CREATE,
          ChangeType.CREATE_ENTITY,
          ChangeType.UPSERT,
          ChangeType.DELETE,
          ChangeType.RESTATE);
  private static final Urn TEST_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)");
  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(SchemaFieldSideEffect.class.getName())
          .enabled(true)
          .supportedOperations(
              SUPPORTED_CHANGE_TYPES.stream()
                  .map(ChangeType::toString)
                  .collect(Collectors.toList()))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(DATASET_ENTITY_NAME)
                      .aspectName(SCHEMA_METADATA_ASPECT_NAME)
                      .build(),
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(DATASET_ENTITY_NAME)
                      .aspectName(STATUS_ASPECT_NAME)
                      .build()))
          .build();

  private CachingAspectRetriever mockAspectRetriever;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setup() {
    mockAspectRetriever = mock(CachingAspectRetriever.class);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .cachingAspectRetriever(mockAspectRetriever)
            .graphRetriever(GraphRetriever.EMPTY)
            .build();
  }

  @Test
  public void schemaMetadataToSchemaFieldKeyTest() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();

    List<MCPItem> testOutput;
    for (ChangeType changeType :
        List.of(ChangeType.CREATE, ChangeType.CREATE_ENTITY, ChangeType.UPSERT)) {
      // Run test
      ChangeItemImpl schemaMetadataChangeItem =
          ChangeItemImpl.builder()
              .urn(TEST_URN)
              .aspectName(SCHEMA_METADATA_ASPECT_NAME)
              .changeType(changeType)
              .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
              .aspectSpec(
                  TEST_REGISTRY
                      .getEntitySpec(DATASET_ENTITY_NAME)
                      .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
              .recordTemplate(schemaMetadata)
              .auditStamp(AuditStampUtils.createDefaultAuditStamp())
              .build(mockAspectRetriever);
      testOutput =
          test.postMCPSideEffect(
                  OperationFingerprint.EMPTY,
                  List.of(
                      MCLItemImpl.builder()
                          .build(
                              schemaMetadataChangeItem,
                              null,
                              null,
                              retrieverContext.getAspectRetriever())),
                  retrieverContext)
              .toList();

      // Verify test
      switch (changeType) {
        default -> {
          assertEquals(
              testOutput.size(), 2, "Unexpected output items for changeType:" + changeType);

          assertEquals(
              testOutput,
              List.of(
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)"))
                      .aspectName(SCHEMA_FIELD_ALIASES_ASPECT)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(SCHEMA_FIELD_ALIASES_ASPECT))
                      .recordTemplate(
                          new SchemaFieldAliases()
                              .setAliases(
                                  new UrnArray(
                                      List.of(
                                          UrnUtils.getUrn(
                                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)")))))
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(schemaMetadataChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever),
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"))
                      .aspectName(SCHEMA_FIELD_ALIASES_ASPECT)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(SCHEMA_FIELD_ALIASES_ASPECT))
                      .recordTemplate(
                          new SchemaFieldAliases()
                              .setAliases(
                                  new UrnArray(
                                      List.of(
                                          UrnUtils.getUrn(
                                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)")))))
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(schemaMetadataChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever)));
        }
      }
    }
  }

  @Test
  public void statusToSchemaFieldStatusTest() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Status status = new Status().setRemoved(true);

    // Case 1. schemaMetadata (exists), then status updated
    reset(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(mockAspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class),
            eq(Set.of(TEST_URN)),
            eq(Set.of(SCHEMA_METADATA_ASPECT_NAME))))
        .thenReturn(
            Map.of(
                TEST_URN, Map.of(SCHEMA_METADATA_ASPECT_NAME, new Aspect(schemaMetadata.data()))));

    List<MCPItem> testOutput;
    for (ChangeType changeType : List.of(ChangeType.CREATE, ChangeType.UPSERT)) {
      // Run Status test
      ChangeItemImpl statusChangeItem =
          ChangeItemImpl.builder()
              .urn(TEST_URN)
              .aspectName(STATUS_ASPECT_NAME)
              .changeType(changeType)
              .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
              .aspectSpec(
                  TEST_REGISTRY
                      .getEntitySpec(DATASET_ENTITY_NAME)
                      .getAspectSpec(STATUS_ASPECT_NAME))
              .recordTemplate(status)
              .auditStamp(AuditStampUtils.createDefaultAuditStamp())
              .build(mockAspectRetriever);
      testOutput =
          test.postMCPSideEffect(
                  OperationFingerprint.EMPTY,
                  List.of(
                      MCLItemImpl.builder()
                          .build(
                              statusChangeItem, null, null, retrieverContext.getAspectRetriever())),
                  retrieverContext)
              .collect(Collectors.toList());

      // Verify test
      switch (changeType) {
        default -> {
          assertEquals(
              testOutput.size(), 2, "Unexpected output items for changeType:" + changeType);

          assertEquals(
              testOutput,
              List.of(
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)"))
                      .aspectName(STATUS_ASPECT_NAME)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(STATUS_ASPECT_NAME))
                      .recordTemplate(status)
                      .auditStamp(statusChangeItem.getAuditStamp())
                      .systemMetadata(statusChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever),
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"))
                      .aspectName(STATUS_ASPECT_NAME)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(STATUS_ASPECT_NAME))
                      .recordTemplate(status)
                      .auditStamp(statusChangeItem.getAuditStamp())
                      .systemMetadata(statusChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever)));
        }
      }
    }

    // Case 2. status (exists), then schemaMetadata
    reset(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(mockAspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(TEST_URN)), eq(Set.of(STATUS_ASPECT_NAME))))
        .thenReturn(Map.of(TEST_URN, Map.of(STATUS_ASPECT_NAME, new Aspect(status.data()))));

    for (ChangeType changeType : List.of(ChangeType.CREATE, ChangeType.UPSERT)) {
      // Run test
      ChangeItemImpl schemaMetadataChangeItem =
          ChangeItemImpl.builder()
              .urn(TEST_URN)
              .aspectName(SCHEMA_METADATA_ASPECT_NAME)
              .changeType(changeType)
              .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
              .aspectSpec(
                  TEST_REGISTRY
                      .getEntitySpec(DATASET_ENTITY_NAME)
                      .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
              .recordTemplate(schemaMetadata)
              .auditStamp(AuditStampUtils.createDefaultAuditStamp())
              .build(mockAspectRetriever);
      testOutput =
          test.postMCPSideEffect(
                  OperationFingerprint.EMPTY,
                  List.of(
                      MCLItemImpl.builder()
                          .build(
                              schemaMetadataChangeItem,
                              null,
                              null,
                              retrieverContext.getAspectRetriever())),
                  retrieverContext)
              .collect(Collectors.toList());

      // Verify test
      switch (changeType) {
        default -> {
          assertEquals(
              testOutput.size(), 4, "Unexpected output items for changeType:" + changeType);

          assertEquals(
              testOutput,
              List.of(
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)"))
                      .aspectName(STATUS_ASPECT_NAME)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(STATUS_ASPECT_NAME))
                      .recordTemplate(status)
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(schemaMetadataChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever),
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"))
                      .aspectName(STATUS_ASPECT_NAME)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(STATUS_ASPECT_NAME))
                      .recordTemplate(status)
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(schemaMetadataChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever),
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)"))
                      .aspectName(SCHEMA_FIELD_ALIASES_ASPECT)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(SCHEMA_FIELD_ALIASES_ASPECT))
                      .recordTemplate(
                          new SchemaFieldAliases()
                              .setAliases(
                                  new UrnArray(
                                      List.of(
                                          UrnUtils.getUrn(
                                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)")))))
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(schemaMetadataChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever),
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"))
                      .aspectName(SCHEMA_FIELD_ALIASES_ASPECT)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(SCHEMA_FIELD_ALIASES_ASPECT))
                      .recordTemplate(
                          new SchemaFieldAliases()
                              .setAliases(
                                  new UrnArray(
                                      List.of(
                                          UrnUtils.getUrn(
                                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)")))))
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(schemaMetadataChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever)));
        }
      }
    }
  }

  @Test
  public void schemaMetadataDeleteTest() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();

    // Run test
    MCLItem schemaMetadataChangeItem =
        MCLItemImpl.builder()
            .metadataChangeLog(
                new MetadataChangeLog()
                    .setChangeType(ChangeType.DELETE)
                    .setEntityUrn(TEST_URN)
                    .setEntityType(DATASET_ENTITY_NAME)
                    .setAspectName(SCHEMA_METADATA_ASPECT_NAME)
                    .setPreviousAspectValue(GenericRecordUtils.serializeAspect(schemaMetadata))
                    .setCreated(AuditStampUtils.createDefaultAuditStamp()))
            .build(retrieverContext.getAspectRetriever());

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY, List.of(schemaMetadataChangeItem), retrieverContext)
            .toList();

    List<MCPItem> expectedEveryAspectPerField = new ArrayList<>();
    for (String schemaField :
        List.of(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)",
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)")) {
      for (AspectSpec aspectSpec :
          TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME).getAspectSpecs()) {
        expectedEveryAspectPerField.add(
            DeleteItemImpl.builder()
                .urn(UrnUtils.getUrn(schemaField))
                .aspectName(aspectSpec.getName())
                .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                .aspectSpec(aspectSpec)
                .build(retrieverContext.getAspectRetriever()));
      }
    }

    assertEquals(
        testOutput.size(),
        expectedEveryAspectPerField.size(),
        "Unexpected output items for changeType:" + ChangeType.DELETE);
    assertEquals(
        testOutput.stream()
            .filter(item -> item.getAspectName().equals(SCHEMA_FIELD_KEY_ASPECT))
            .count(),
        2,
        "Expected both key aspects");

    assertEquals(testOutput, expectedEveryAspectPerField);
  }

  @Test
  public void statusDeleteTest() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    Status status = new Status().setRemoved(false);

    // mock response
    reset(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(mockAspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(TEST_URN)), anySet()))
        .thenReturn(
            Map.of(
                TEST_URN,
                Map.of(SCHEMA_METADATA_ASPECT_NAME, new Aspect(getTestSchemaMetadata().data()))));

    // Run test
    MCLItem statusChangeItem =
        MCLItemImpl.builder()
            .metadataChangeLog(
                new MetadataChangeLog()
                    .setChangeType(ChangeType.DELETE)
                    .setEntityUrn(TEST_URN)
                    .setEntityType(DATASET_ENTITY_NAME)
                    .setAspectName(STATUS_ASPECT_NAME)
                    .setPreviousAspectValue(GenericRecordUtils.serializeAspect(status))
                    .setCreated(AuditStampUtils.createDefaultAuditStamp()))
            .build(retrieverContext.getAspectRetriever());

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY, List.of(statusChangeItem), retrieverContext)
            .toList();

    List<MCPItem> expectedStatusDeletePerField = new ArrayList<>();
    for (String schemaField :
        List.of(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)",
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)")) {
      for (AspectSpec aspectSpec :
          List.of(
              TEST_REGISTRY
                  .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                  .getAspectSpec(STATUS_ASPECT_NAME))) {
        expectedStatusDeletePerField.add(
            DeleteItemImpl.builder()
                .urn(UrnUtils.getUrn(schemaField))
                .aspectName(aspectSpec.getName())
                .auditStamp(statusChangeItem.getAuditStamp())
                .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                .aspectSpec(aspectSpec)
                .build(retrieverContext.getAspectRetriever()));
      }
    }

    assertEquals(
        testOutput.size(),
        expectedStatusDeletePerField.size(),
        "Unexpected output items for changeType:" + ChangeType.DELETE);
    assertEquals(
        testOutput.stream().filter(item -> item.getAspectName().equals(STATUS_ASPECT_NAME)).count(),
        2,
        "Expected both status aspects");
    assertEquals(testOutput, expectedStatusDeletePerField);
  }

  @Test
  public void schemaMetadataRemovedFieldTest() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);

    SchemaMetadata previousSchemaMetadata = getTestSchemaMetadata();
    SchemaMetadata currentSchemaMetadata = getTestSchemaMetadataWithRemovedField();

    List<MCPItem> testOutput;
    for (ChangeType changeType : List.of(ChangeType.UPSERT)) {
      // Run test
      ChangeItemImpl schemaMetadataChangeItem =
          ChangeItemImpl.builder()
              .urn(TEST_URN)
              .aspectName(SCHEMA_METADATA_ASPECT_NAME)
              .changeType(changeType)
              .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
              .aspectSpec(
                  TEST_REGISTRY
                      .getEntitySpec(DATASET_ENTITY_NAME)
                      .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
              .recordTemplate(currentSchemaMetadata)
              .auditStamp(AuditStampUtils.createDefaultAuditStamp())
              .build(mockAspectRetriever);
      testOutput =
          test.postMCPSideEffect(
                  OperationFingerprint.EMPTY,
                  List.of(
                      MCLItemImpl.builder()
                          .build(
                              schemaMetadataChangeItem,
                              // populate previous item with the now removed field
                              previousSchemaMetadata,
                              null,
                              retrieverContext.getAspectRetriever())),
                  retrieverContext)
              .toList();

      // Verify test
      switch (changeType) {
        default -> {
          assertEquals(
              testOutput.size(), 1, "Unexpected output items for changeType:" + changeType);

          assertEquals(
              testOutput,
              List.of(
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"))
                      .aspectName(STATUS_ASPECT_NAME)
                      .changeType(changeType)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(STATUS_ASPECT_NAME))
                      .recordTemplate(new Status().setRemoved(true))
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(schemaMetadataChangeItem.getSystemMetadata())
                      .build(mockAspectRetriever)));
        }
      }
    }
  }

  @Test
  public void schemaMetadataRemovedFieldWhenThePreviousValueHoldsAnUnknownUnionMember() {
    // After a rollback, post-commit side effects get a previous value a newer version wrote,
    // unvalidated: it can hold union members this version doesn't know. The removed field must
    // still be marked removed.
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(getTestSchemaMetadataWithRemovedField())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);
    Urn removedField =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)");

    for (String unknownMemberAt : List.of("kept field", "removed field", "platformSchema")) {
      SchemaMetadata previous = getTestSchemaMetadata();
      DataMap unknownMember =
          new DataMap(Map.of("com.linkedin.schema.TypeFromNewerBuild", new DataMap()));
      switch (unknownMemberAt) {
        case "kept field" ->
            previous.getFields().get(0).getType().data().put("type", unknownMember);
        case "removed field" ->
            previous.getFields().get(1).getType().data().put("type", unknownMember);
        default -> previous.data().put("platformSchema", unknownMember);
      }
      MCLItem item =
          MCLItemImpl.builder()
              .build(schemaMetadataChangeItem, null, null, retrieverContext.getAspectRetriever())
              .withPreviousRecordTemplate(previous);

      List<MCPItem> testOutput =
          test.postMCPSideEffect(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
              .toList();

      assertTrue(
          testOutput.stream()
              .anyMatch(
                  out ->
                      out.getUrn().equals(removedField)
                          && STATUS_ASPECT_NAME.equals(out.getAspectName())
                          && new Status().setRemoved(true).equals(out.getRecordTemplate())),
          "Removed field not marked removed with an unknown union member in the "
              + unknownMemberAt);
    }
  }

  private static SchemaMetadata getTestSchemaMetadata() {
    String rawSchemaMetadataString =
        "{\"foreignKeys\":[{\"name\":\"user id\",\"sourceFields\":[\"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)\"],\"foreignFields\":[\"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD),user_id)\"],\"foreignDataset\":\"urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)\"}],\"platformSchema\":{\"com.linkedin.schema.KafkaSchema\":{\"documentSchemaType\":\"AVRO\",\"documentSchema\":\"{\\\"type\\\":\\\"record\\\",\\\"name\\\":\\\"SampleHiveSchema\\\",\\\"namespace\\\":\\\"com.linkedin.dataset\\\",\\\"doc\\\":\\\"Sample Hive dataset\\\",\\\"fields\\\":[{\\\"name\\\":\\\"field_foo\\\",\\\"type\\\":[\\\"string\\\"]},{\\\"name\\\":\\\"field_bar\\\",\\\"type\\\":[\\\"boolean\\\"]}]}\"}},\"created\":{\"actor\":\"urn:li:corpuser:jdoe\",\"time\":1674291843000},\"lastModified\":{\"actor\":\"urn:li:corpuser:jdoe\",\"time\":1674291843000},\"fields\":[{\"nullable\":false,\"fieldPath\":\"user_id\",\"description\":\"Id of the user created\",\"isPartOfKey\":false,\"type\":{\"type\":{\"com.linkedin.schema.BooleanType\":{}}},\"recursive\":false,\"nativeDataType\":\"varchar(100)\"},{\"nullable\":false,\"fieldPath\":\"user_name\",\"description\":\"Name of the user who signed up\",\"isPartOfKey\":false,\"type\":{\"type\":{\"com.linkedin.schema.BooleanType\":{}}},\"recursive\":false,\"nativeDataType\":\"boolean\"}],\"schemaName\":\"SampleHiveSchema\",\"version\":0,\"hash\":\"\",\"platform\":\"urn:li:dataPlatform:hive\"}";
    ByteString rawSchemaMetadataBytes =
        ByteString.copyString(rawSchemaMetadataString, StandardCharsets.UTF_8);
    return GenericRecordUtils.deserializeAspect(
        rawSchemaMetadataBytes, "application/json", SchemaMetadata.class);
  }

  private static SchemaMetadata getTestSchemaMetadataWithRemovedField() {
    String rawSchemaMetadataString =
        "{\"foreignKeys\":[{\"name\":\"user id\",\"sourceFields\":[\"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)\"],\"foreignFields\":[\"urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD),user_id)\"],\"foreignDataset\":\"urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)\"}],\"platformSchema\":{\"com.linkedin.schema.KafkaSchema\":{\"documentSchemaType\":\"AVRO\",\"documentSchema\":\"{\\\"type\\\":\\\"record\\\",\\\"name\\\":\\\"SampleHiveSchema\\\",\\\"namespace\\\":\\\"com.linkedin.dataset\\\",\\\"doc\\\":\\\"Sample Hive dataset\\\",\\\"fields\\\":[{\\\"name\\\":\\\"field_foo\\\",\\\"type\\\":[\\\"string\\\"]},{\\\"name\\\":\\\"field_bar\\\",\\\"type\\\":[\\\"boolean\\\"]}]}\"}},\"created\":{\"actor\":\"urn:li:corpuser:jdoe\",\"time\":1674291843000},\"lastModified\":{\"actor\":\"urn:li:corpuser:jdoe\",\"time\":1674291843000},\"fields\":[{\"nullable\":false,\"fieldPath\":\"user_id\",\"description\":\"Id of the user created\",\"isPartOfKey\":false,\"type\":{\"type\":{\"com.linkedin.schema.BooleanType\":{}}},\"recursive\":false,\"nativeDataType\":\"varchar(100)\"}],\"schemaName\":\"SampleHiveSchema\",\"version\":0,\"hash\":\"\",\"platform\":\"urn:li:dataPlatform:hive\"}";
    ByteString rawSchemaMetadataBytes =
        ByteString.copyString(rawSchemaMetadataString, StandardCharsets.UTF_8);
    return GenericRecordUtils.deserializeAspect(
        rawSchemaMetadataBytes, "application/json", SchemaMetadata.class);
  }

  @Test
  public void schemaMetadataCaseOnlyFieldPathChangeSoftDeletesOldCasing() {
    // The timeline reports a case-only change as a MODIFY (rename), not a REMOVE
    assertEquals(
        softDeletedFieldUrns(
            schemaWithFieldPaths("CUSTOMER_ID", "EMAIL"),
            schemaWithFieldPaths("customer_id", "EMAIL")),
        List.of(fieldUrn("CUSTOMER_ID")));
    assertEquals(
        softDeletedFieldUrns(
            schemaWithFieldPaths("customer_id", "EMAIL"),
            schemaWithFieldPaths("CUSTOMER_ID", "EMAIL")),
        List.of(fieldUrn("customer_id")));
  }

  @Test
  public void schemaMetadataV2NestedFieldPathCaseChangeSoftDeletesOldPaths() {
    assertEquals(
        softDeletedFieldUrns(
            schemaWithFieldPaths(
                "[version=2.0].[type=struct].ADDRESS",
                "[version=2.0].[type=struct].ADDRESS.[type=string].CITY"),
            schemaWithFieldPaths(
                "[version=2.0].[type=struct].address",
                "[version=2.0].[type=struct].address.[type=string].city")),
        List.of(
            fieldUrn("[version=2.0].[type=struct].ADDRESS"),
            fieldUrn("[version=2.0].[type=struct].ADDRESS.[type=string].CITY")));
  }

  @Test
  public void schemaMetadataKeepsFieldsDifferingOnlyByCase() {
    // Quoted identifiers allow two columns whose names differ only by case; both stay live
    assertEquals(
        softDeletedFieldUrns(
            schemaWithFieldPaths("CUSTOMER_ID", "customer_id", "EMAIL"),
            schemaWithFieldPaths("CUSTOMER_ID", "customer_id")),
        List.of(fieldUrn("EMAIL")));
    assertEquals(
        softDeletedFieldUrns(
            schemaWithFieldPaths("CUSTOMER_ID"),
            schemaWithFieldPaths("CUSTOMER_ID", "customer_id")),
        List.of());
  }

  @Test
  public void schemaMetadataDroppingOneCaseVariantSoftDeletesOnlyThatField() {
    assertEquals(
        softDeletedFieldUrns(schemaWithFieldPaths("A", "a"), schemaWithFieldPaths("a")),
        List.of(fieldUrn("A")));
  }

  @Test
  public void schemaMetadataRenamedFieldSoftDeletesOldPath() {
    // Same type and description: the timeline reports this as a rename (MODIFY), not a REMOVE
    assertEquals(
        softDeletedFieldUrns(schemaWithFieldPaths("foo", "id"), schemaWithFieldPaths("bar", "id")),
        List.of(fieldUrn("foo")));
  }

  @Test
  public void schemaMetadataV1ToV2FieldPathKeepsV1Alias() {
    // The v1 path stays an alias of the v2 field (SchemaFieldUtils.getSchemaFieldAliases)
    assertEquals(
        softDeletedFieldUrns(
            schemaWithFieldPaths("col"), schemaWithFieldPaths("[version=2.0].[type=string].col")),
        List.of());
  }

  @Test
  public void schemaMetadataV2TypeChangeSoftDeletesOldV2PathOnly() {
    assertEquals(
        softDeletedFieldUrns(
            schemaWithFieldPaths("[version=2.0].[type=long].col"),
            schemaWithFieldPaths("[version=2.0].[type=string].col")),
        List.of(fieldUrn("[version=2.0].[type=long].col")));
  }

  @Test
  public void schemaMetadataReappearingFieldIsRestoredWithoutDatasetStatus() {
    // No dataset status aspect is stored, so nothing else would reset A after A -> a -> A
    assertEquals(
        schemaFieldStatusChanges(schemaWithFieldPaths("a"), schemaWithFieldPaths("A")),
        Map.of(fieldUrn("a"), true, fieldUrn("A"), false));
  }

  @Test
  public void schemaMetadataReappearingFieldFollowsStoredDatasetStatus() {
    // With a stored dataset status, every current field mirrors it instead of the removed=false
    // default for new fields: a soft-deleted dataset keeps its reappearing field soft-deleted.
    stubLatestAspects(Map.of(STATUS_ASPECT_NAME, new Aspect(new Status().setRemoved(true).data())));
    assertEquals(
        schemaFieldStatusChanges(schemaWithFieldPaths("a"), schemaWithFieldPaths("A")),
        Map.of(fieldUrn("a"), true, fieldUrn("A"), true));
  }

  /** Runs an UPSERT of {@code current} over {@code previous} and returns soft-deleted fields. */
  private List<Urn> softDeletedFieldUrns(SchemaMetadata previous, SchemaMetadata current) {
    return schemaFieldStatusChanges(previous, current).entrySet().stream()
        .filter(Map.Entry::getValue)
        .map(Map.Entry::getKey)
        .sorted(Comparator.comparing(Urn::toString))
        .toList();
  }

  /** Runs an UPSERT of {@code current} over {@code previous}; returns field URN to removed. */
  private Map<Urn, Boolean> schemaFieldStatusChanges(
      SchemaMetadata previous, SchemaMetadata current) {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(current)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);
    return test.postMCPSideEffect(
            OperationFingerprint.EMPTY,
            List.of(
                MCLItemImpl.builder()
                    .build(
                        schemaMetadataChangeItem,
                        previous,
                        null,
                        retrieverContext.getAspectRetriever())),
            retrieverContext)
        .filter(item -> STATUS_ASPECT_NAME.equals(item.getAspectName()))
        .collect(
            Collectors.toMap(
                MCPItem::getUrn, item -> new Status(item.getRecordTemplate().data()).isRemoved()));
  }

  private static SchemaMetadata schemaWithFieldPaths(String... fieldPaths) {
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    schemaMetadata.setForeignKeys(new ForeignKeyConstraintArray());
    schemaMetadata.setFields(
        new SchemaFieldArray(
            Arrays.stream(fieldPaths)
                .map(
                    fieldPath ->
                        new SchemaField()
                            .setFieldPath(fieldPath)
                            .setNullable(true)
                            .setNativeDataType("varchar")
                            .setType(
                                new SchemaFieldDataType()
                                    .setType(SchemaFieldDataType.Type.create(new StringType()))))
                .toList()));
    return schemaMetadata;
  }

  private static Urn fieldUrn(String fieldPath) {
    return SchemaFieldUtils.generateSchemaFieldUrn(TEST_URN, fieldPath);
  }

  @Test
  public void schemaMetadataRestateAliasesTest() throws CloneNotSupportedException {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();

    List<MCPItem> testOutput;
    for (ChangeType changeType : List.of(ChangeType.RESTATE)) {
      // Run test with RESTATE MCP
      SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
      MetadataChangeProposal restateMCP =
          new MetadataChangeProposal()
              .setEntityUrn(TEST_URN)
              .setChangeType(changeType)
              .setAspectName(SCHEMA_METADATA_ASPECT_NAME)
              .setEntityType(TEST_URN.getEntityType())
              .setSystemMetadata(systemMetadata)
              .setAspect(GenericRecordUtils.serializeAspect(schemaMetadata));

      MCPItem schemaMetadataChangeItem =
          TestMCP.builder()
              .urn(TEST_URN)
              .metadataChangeProposal(restateMCP)
              .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
              .changeType(changeType)
              .aspectSpec(
                  TEST_REGISTRY
                      .getEntitySpec(DATASET_ENTITY_NAME)
                      .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
              .auditStamp(AuditStampUtils.createDefaultAuditStamp())
              .systemMetadata(systemMetadata)
              .build();

      testOutput =
          test.postMCPSideEffect(
                  OperationFingerprint.EMPTY,
                  List.of(
                      MCLItemImpl.builder()
                          .build(
                              schemaMetadataChangeItem,
                              schemaMetadata,
                              schemaMetadataChangeItem.getSystemMetadata(),
                              retrieverContext.getAspectRetriever())),
                  retrieverContext)
              .toList();

      // Verify test
      switch (changeType) {
        default -> {
          assertEquals(
              testOutput.size(), 2, "Unexpected output items for changeType:" + changeType);

          assertEquals(
              testOutput,
              List.of(
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)"))
                      .aspectName(SCHEMA_FIELD_ALIASES_ASPECT)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(SCHEMA_FIELD_ALIASES_ASPECT))
                      .recordTemplate(
                          new SchemaFieldAliases()
                              .setAliases(
                                  new UrnArray(
                                      List.of(
                                          UrnUtils.getUrn(
                                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)")))))
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(systemMetadata)
                      .build(mockAspectRetriever),
                  ChangeItemImpl.builder()
                      .urn(
                          UrnUtils.getUrn(
                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"))
                      .aspectName(SCHEMA_FIELD_ALIASES_ASPECT)
                      .changeType(ChangeType.UPSERT)
                      .entitySpec(TEST_REGISTRY.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(
                          TEST_REGISTRY
                              .getEntitySpec(SCHEMA_FIELD_ENTITY_NAME)
                              .getAspectSpec(SCHEMA_FIELD_ALIASES_ASPECT))
                      .recordTemplate(
                          new SchemaFieldAliases()
                              .setAliases(
                                  new UrnArray(
                                      List.of(
                                          UrnUtils.getUrn(
                                              "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)")))))
                      .auditStamp(schemaMetadataChangeItem.getAuditStamp())
                      .systemMetadata(systemMetadata)
                      .build(mockAspectRetriever)));
        }
      }
    }
  }

  @Test
  public void domainsToSchemaFieldDomainsTest() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    stubSchemaMetadataStored(schemaMetadata);

    ChangeItemImpl domainsChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(DOMAINS_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(DOMAINS_ASPECT_NAME))
            .recordTemplate(domains)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            domainsChangeItem, null, null, retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(testOutput.size(), 2);
    assertEquals(
        testOutput.stream().map(MCPItem::getAspectName).collect(Collectors.toSet()),
        Set.of(DOMAINS_ASPECT_NAME));
    assertEquals(
        testOutput.stream()
            .map(item -> item.getAspect(Domains.class).getDomains())
            .collect(Collectors.toSet()),
        Set.of(domains.getDomains()));
  }

  @Test
  public void domainsFlagOffEmitsNoDomainMcps() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(false);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    stubSchemaMetadataStored(schemaMetadata);

    ChangeItemImpl domainsChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(DOMAINS_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(DOMAINS_ASPECT_NAME))
            .recordTemplate(domains)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            domainsChangeItem, null, null, retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(testOutput.size(), 0);
  }

  @Test
  public void mirroredDomainMcpsHaveIndependentRecordsAfterDomainsSync() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    stubSchemaMetadataStored(schemaMetadata);

    ChangeItemImpl domainsChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(DOMAINS_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(DOMAINS_ASPECT_NAME))
            .recordTemplate(domains)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<ChangeMCP> fieldDomainMcps =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            domainsChangeItem, null, null, retrieverContext.getAspectRetriever())),
                retrieverContext)
            .map(item -> (ChangeMCP) item)
            .toList();

    assertEquals(fieldDomainMcps.size(), 2);
    assertNotSame(
        fieldDomainMcps.get(0).getRecordTemplate().data(),
        fieldDomainMcps.get(1).getRecordTemplate().data());

    DomainsSyncMutationHook domainsSync = new DomainsSyncMutationHook();
    domainsSync.setConfig(
        AspectPluginConfig.builder()
            .className(DomainsSyncMutationHook.class.getName())
            .enabled(true)
            .supportedOperations(List.of("UPSERT"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName("*")
                        .aspectName(DOMAINS_ASPECT_NAME)
                        .build()))
            .build());
    domainsSync
        .applyWriteMutation(OperationFingerprint.EMPTY, fieldDomainMcps, retrieverContext)
        .toList();

    Domains domains0 = fieldDomainMcps.get(0).getAspect(Domains.class);
    Domains domains1 = fieldDomainMcps.get(1).getAspect(Domains.class);
    assertNotSame(domains0.data(), domains1.data());
    assertTrue(domains0.hasDomainAssociations());
    assertTrue(domains1.hasDomainAssociations());
    assertEquals(domains0.getDomainAssociations(), domains1.getDomainAssociations());

    // Mutating one field's Domains must not leak into the other.
    domains0.setDomains(new UrnArray(List.of(UrnUtils.getUrn("urn:li:domain:other"))));
    assertNotEquals(domains0.getDomains(), domains1.getDomains());
  }

  @Test
  public void ownershipToSchemaFieldOwnershipTest() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setOwnershipEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Ownership ownership = testOwnership();

    stubSchemaMetadataStored(schemaMetadata);

    ChangeItemImpl ownershipChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(OWNERSHIP_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(OWNERSHIP_ASPECT_NAME))
            .recordTemplate(ownership)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            ownershipChangeItem,
                            null,
                            null,
                            retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(testOutput.size(), 2);
    assertEquals(
        testOutput.stream().map(MCPItem::getAspectName).collect(Collectors.toSet()),
        Set.of(OWNERSHIP_ASPECT_NAME));
    assertEquals(
        testOutput.stream()
            .map(item -> item.getAspect(Ownership.class).getOwners())
            .collect(Collectors.toSet()),
        Set.of(ownership.getOwners()));
  }

  @Test
  public void ownershipFlagOffEmitsNoOwnershipMcps() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setOwnershipEnabled(false);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Ownership ownership = testOwnership();

    stubSchemaMetadataStored(schemaMetadata);

    ChangeItemImpl ownershipChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(OWNERSHIP_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(OWNERSHIP_ASPECT_NAME))
            .recordTemplate(ownership)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            ownershipChangeItem,
                            null,
                            null,
                            retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(testOutput.size(), 0);
  }

  @Test
  public void schemaMetadataAfterDomainsMirrorsStoredDomains() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    stubLatestAspects(Map.of(DOMAINS_ASPECT_NAME, new Aspect(domains.data())));

    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(schemaMetadata)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            schemaMetadataChangeItem,
                            null,
                            null,
                            retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(
        testOutput.stream()
            .filter(item -> DOMAINS_ASPECT_NAME.equals(item.getAspectName()))
            .count(),
        2);
    assertEquals(
        testOutput.stream()
            .filter(item -> DOMAINS_ASPECT_NAME.equals(item.getAspectName()))
            .map(item -> item.getAspect(Domains.class).getDomains())
            .collect(Collectors.toSet()),
        Set.of(domains.getDomains()));
    assertTrue(
        testOutput.stream()
            .anyMatch(item -> SCHEMA_FIELD_ALIASES_ASPECT.equals(item.getAspectName())));
  }

  @Test
  public void schemaMetadataAfterOwnershipMirrorsStoredOwnership() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setOwnershipEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Ownership ownership = testOwnership();

    stubLatestAspects(Map.of(OWNERSHIP_ASPECT_NAME, new Aspect(ownership.data())));

    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(schemaMetadata)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            schemaMetadataChangeItem,
                            null,
                            null,
                            retrieverContext.getAspectRetriever())),
                retrieverContext)
            .toList();

    assertEquals(
        testOutput.stream()
            .filter(item -> OWNERSHIP_ASPECT_NAME.equals(item.getAspectName()))
            .count(),
        2);
    assertEquals(
        testOutput.stream()
            .filter(item -> OWNERSHIP_ASPECT_NAME.equals(item.getAspectName()))
            .map(item -> item.getAspect(Ownership.class).getOwners())
            .collect(Collectors.toSet()),
        Set.of(ownership.getOwners()));
  }

  @Test
  public void domainsDeleteMirrorsToSchemaFields() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    Domains domains = testDomains();

    stubSchemaMetadataStored(getTestSchemaMetadata());

    MCLItem domainsDeleteItem =
        MCLItemImpl.builder()
            .metadataChangeLog(
                new MetadataChangeLog()
                    .setChangeType(ChangeType.DELETE)
                    .setEntityUrn(TEST_URN)
                    .setEntityType(DATASET_ENTITY_NAME)
                    .setAspectName(DOMAINS_ASPECT_NAME)
                    .setPreviousAspectValue(GenericRecordUtils.serializeAspect(domains))
                    .setCreated(AuditStampUtils.createDefaultAuditStamp()))
            .build(retrieverContext.getAspectRetriever());

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY, List.of(domainsDeleteItem), retrieverContext)
            .toList();

    assertEquals(testOutput.size(), 2);
    assertEquals(
        testOutput.stream().map(MCPItem::getAspectName).collect(Collectors.toSet()),
        Set.of(DOMAINS_ASPECT_NAME));
    assertTrue(testOutput.stream().allMatch(item -> item instanceof DeleteItemImpl));
    assertEquals(
        testOutput.stream().map(item -> item.getUrn().toString()).collect(Collectors.toSet()),
        Set.of(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)",
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"));
  }

  @Test
  public void ownershipDeleteMirrorsToSchemaFields() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setOwnershipEnabled(true);
    Ownership ownership = testOwnership();

    stubSchemaMetadataStored(getTestSchemaMetadata());

    MCLItem ownershipDeleteItem =
        MCLItemImpl.builder()
            .metadataChangeLog(
                new MetadataChangeLog()
                    .setChangeType(ChangeType.DELETE)
                    .setEntityUrn(TEST_URN)
                    .setEntityType(DATASET_ENTITY_NAME)
                    .setAspectName(OWNERSHIP_ASPECT_NAME)
                    .setPreviousAspectValue(GenericRecordUtils.serializeAspect(ownership))
                    .setCreated(AuditStampUtils.createDefaultAuditStamp()))
            .build(retrieverContext.getAspectRetriever());

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY, List.of(ownershipDeleteItem), retrieverContext)
            .toList();

    assertEquals(testOutput.size(), 2);
    assertEquals(
        testOutput.stream().map(MCPItem::getAspectName).collect(Collectors.toSet()),
        Set.of(OWNERSHIP_ASPECT_NAME));
    assertTrue(testOutput.stream().allMatch(item -> item instanceof DeleteItemImpl));
    assertEquals(
        testOutput.stream().map(item -> item.getUrn().toString()).collect(Collectors.toSet()),
        Set.of(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)",
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"));
  }

  @Test
  public void domainsDeleteFlagOffEmitsNoDeletes() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(false);
    Domains domains = testDomains();

    stubSchemaMetadataStored(getTestSchemaMetadata());

    MCLItem domainsDeleteItem =
        MCLItemImpl.builder()
            .metadataChangeLog(
                new MetadataChangeLog()
                    .setChangeType(ChangeType.DELETE)
                    .setEntityUrn(TEST_URN)
                    .setEntityType(DATASET_ENTITY_NAME)
                    .setAspectName(DOMAINS_ASPECT_NAME)
                    .setPreviousAspectValue(GenericRecordUtils.serializeAspect(domains))
                    .setCreated(AuditStampUtils.createDefaultAuditStamp()))
            .build(retrieverContext.getAspectRetriever());

    List<MCPItem> testOutput =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY, List.of(domainsDeleteItem), retrieverContext)
            .toList();

    assertEquals(testOutput.size(), 0);
  }

  @Test
  public void schemaMetadataUpsertMirrorsDomainsOnlyForNewFields() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata previousSchema = getTestSchemaMetadataWithRemovedField(); // user_id only
    SchemaMetadata currentSchema = getTestSchemaMetadata(); // user_id + user_name
    Domains domains = testDomains();

    stubLatestAspects(Map.of(DOMAINS_ASPECT_NAME, new Aspect(domains.data())));

    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(currentSchema)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> domainMirrors =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            schemaMetadataChangeItem,
                            previousSchema,
                            null,
                            retrieverContext.getAspectRetriever())),
                retrieverContext)
            .filter(item -> DOMAINS_ASPECT_NAME.equals(item.getAspectName()))
            .toList();

    assertEquals(domainMirrors.size(), 1);
    assertEquals(
        domainMirrors.get(0).getUrn().toString(),
        "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)");
  }

  @Test
  public void schemaMetadataUpsertSkipsDomainMirrorsForUnchangedFields() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    stubLatestAspects(Map.of(DOMAINS_ASPECT_NAME, new Aspect(domains.data())));

    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(schemaMetadata)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    long domainMirrorCount =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            schemaMetadataChangeItem,
                            schemaMetadata,
                            null,
                            retrieverContext.getAspectRetriever())),
                retrieverContext)
            .filter(item -> DOMAINS_ASPECT_NAME.equals(item.getAspectName()))
            .count();

    assertEquals(domainMirrorCount, 0);
  }

  @Test
  public void schemaMetadataRestateMirrorsDomainsForAllFields() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    stubLatestAspects(Map.of(DOMAINS_ASPECT_NAME, new Aspect(domains.data())));

    MCLItem restateItem =
        MCLItemImpl.builder()
            .metadataChangeLog(
                new MetadataChangeLog()
                    .setEntityUrn(TEST_URN)
                    .setEntityType(DATASET_ENTITY_NAME)
                    .setChangeType(ChangeType.RESTATE)
                    .setAspectName(SCHEMA_METADATA_ASPECT_NAME)
                    .setAspect(GenericRecordUtils.serializeAspect(schemaMetadata))
                    .setPreviousAspectValue(GenericRecordUtils.serializeAspect(schemaMetadata))
                    .setCreated(AuditStampUtils.createDefaultAuditStamp()))
            .build(retrieverContext.getAspectRetriever());

    long domainMirrorCount =
        test.postMCPSideEffect(OperationFingerprint.EMPTY, List.of(restateItem), retrieverContext)
            .filter(item -> DOMAINS_ASPECT_NAME.equals(item.getAspectName()))
            .count();

    assertEquals(domainMirrorCount, 2);
  }

  @Test
  public void schemaMetadataSystemUpdateMirrorsDomainsForAllFields() {
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    systemMetadata.setProperties(
        new com.linkedin.data.template.StringMap(
            Map.of(
                com.linkedin.metadata.Constants.APP_SOURCE,
                com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE)));

    stubLatestAspects(Map.of(DOMAINS_ASPECT_NAME, new Aspect(domains.data())));

    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(schemaMetadata)
            .systemMetadata(systemMetadata)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    long domainMirrorCount =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            schemaMetadataChangeItem,
                            schemaMetadata,
                            null,
                            retrieverContext.getAspectRetriever())),
                retrieverContext)
            .filter(item -> DOMAINS_ASPECT_NAME.equals(item.getAspectName()))
            .count();

    assertEquals(domainMirrorCount, 2);
  }

  @Test
  public void domainsCoBatchedWithUnchangedSchemaMetadataMirrorsAllFields() {
    // schemaMetadata path only mirrors new fields; domains must still fan out when co-batched.
    SchemaFieldSideEffect test = new SchemaFieldSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    test.setDomainEnabled(true);
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    Domains domains = testDomains();

    stubEmptyAspectFetch();

    ChangeItemImpl schemaMetadataChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(SCHEMA_METADATA_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(schemaMetadata)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    ChangeItemImpl domainsChangeItem =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(DOMAINS_ASPECT_NAME)
            .changeType(ChangeType.UPSERT)
            .entitySpec(TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                TEST_REGISTRY.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(DOMAINS_ASPECT_NAME))
            .recordTemplate(domains)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(mockAspectRetriever);

    List<MCPItem> domainMirrors =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                List.of(
                    MCLItemImpl.builder()
                        .build(
                            schemaMetadataChangeItem,
                            schemaMetadata,
                            null,
                            retrieverContext.getAspectRetriever()),
                    MCLItemImpl.builder()
                        .build(
                            domainsChangeItem, null, null, retrieverContext.getAspectRetriever())),
                retrieverContext)
            .filter(item -> DOMAINS_ASPECT_NAME.equals(item.getAspectName()))
            .toList();

    assertEquals(domainMirrors.size(), 2);
    assertEquals(
        domainMirrors.stream().map(item -> item.getUrn().toString()).collect(Collectors.toSet()),
        Set.of(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_id)",
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD),user_name)"));
    assertTrue(domainMirrors.stream().allMatch(item -> item instanceof ChangeItemImpl));
    assertEquals(
        domainMirrors.stream()
            .map(item -> item.getAspect(Domains.class).getDomains())
            .collect(Collectors.toSet()),
        Set.of(domains.getDomains()));
  }

  private void stubSchemaMetadataStored(SchemaMetadata schemaMetadata) {
    stubLatestAspects(Map.of(SCHEMA_METADATA_ASPECT_NAME, new Aspect(schemaMetadata.data())));
  }

  private void stubLatestAspects(Map<String, Aspect> aspectsForTestUrn) {
    reset(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(mockAspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(TEST_URN)), anySet()))
        .thenReturn(Map.of(TEST_URN, aspectsForTestUrn));
  }

  private void stubEmptyAspectFetch() {
    reset(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(mockAspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(TEST_URN)), anySet()))
        .thenReturn(Map.of());
  }

  private static Domains testDomains() {
    return new Domains()
        .setDomains(new UrnArray(List.of(UrnUtils.getUrn("urn:li:domain:finance"))));
  }

  private static Ownership testOwnership() {
    return new Ownership()
        .setOwners(
            new OwnerArray(
                List.of(
                    new Owner()
                        .setOwner(UrnUtils.getUrn("urn:li:corpuser:jdoe"))
                        .setType(OwnershipType.TECHNICAL_OWNER))))
        .setLastModified(AuditStampUtils.createDefaultAuditStamp());
  }

  private static final Urn SNAPSHOT_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created~1,PROD)");

  /** The snapshot's user_id column has a copy, stored under its v1 path; user_name has none. */
  private static final Urn COLUMN_COPY =
      SchemaFieldUtils.generateSchemaFieldUrn(SNAPSHOT_URN, "user_id");

  private void storeSnapshotWithOneColumnCopy() {
    SchemaMetadata schemaMetadata = getTestSchemaMetadata();
    schemaMetadata
        .getFields()
        .get(0)
        .setFieldPath("[version=2.0].[type=struct].[type=string].user_id");
    when(mockAspectRetriever.getLatestAspectObject(
            any(OperationFingerprint.class), eq(SNAPSHOT_URN), eq(SCHEMA_METADATA_ASPECT_NAME)))
        .thenReturn(new Aspect(schemaMetadata.data()));
    SystemAspect key = mock(SystemAspect.class);
    when(key.getSystemMetadata())
        .thenReturn(VersionSnapshotMarker.mark(new SystemMetadata(), COLUMN_COPY));
    when(mockAspectRetriever.getLatestSystemAspects(any(OperationFingerprint.class), anyMap()))
        .thenReturn(Map.of(COLUMN_COPY, Map.of(SCHEMA_FIELD_KEY_ASPECT, key)));
  }

  private List<MCPItem> applyToSnapshot(
      String aspectName, @Nullable RecordTemplate previous, @Nullable RecordTemplate current) {
    SystemMetadata marked =
        VersionSnapshotMarker.mark(
            SystemMetadataUtils.createDefaultSystemMetadata("run-1"), SNAPSHOT_URN);
    marked.getProperties().put(VersionSnapshotMarker.HEAD_KEY, TEST_URN.toString());
    MetadataChangeLog changeLog =
        new MetadataChangeLog()
            .setEntityUrn(SNAPSHOT_URN)
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(aspectName)
            .setChangeType(current == null ? ChangeType.DELETE : ChangeType.UPSERT)
            .setCreated(AuditStampUtils.createDefaultAuditStamp());
    if (current != null) {
      changeLog.setAspect(GenericRecordUtils.serializeAspect(current)).setSystemMetadata(marked);
    }
    if (previous != null) {
      changeLog
          .setPreviousAspectValue(GenericRecordUtils.serializeAspect(previous))
          .setPreviousSystemMetadata(marked);
    }
    return new SchemaFieldSideEffect()
        .setConfig(TEST_PLUGIN_CONFIG)
        .postApply(
            OperationFingerprint.EMPTY,
            List.of(MCLItemImpl.builder().metadataChangeLog(changeLog).build(mockAspectRetriever)),
            retrieverContext)
        .collect(Collectors.toList());
  }

  @DataProvider
  public static Object[][] snapshotStatusChanges() {
    Status live = new Status().setRemoved(false);
    Status removed = new Status().setRemoved(true);
    return new Object[][] {
      {live, removed, true}, {null, removed, true}, {removed, live, false}, {removed, null, false}
    };
  }

  @Test(dataProvider = "snapshotStatusChanges")
  public void snapshotStatusIsMirroredOntoItsColumnCopiesOnly(
      Status previous, Status current, boolean expectedRemoved) {
    storeSnapshotWithOneColumnCopy();

    List<MCPItem> output = applyToSnapshot(STATUS_ASPECT_NAME, previous, current);

    assertEquals(output.size(), 1);
    MCPItem mirrored = output.get(0);
    assertEquals(mirrored.getUrn(), COLUMN_COPY);
    assertEquals(mirrored.getAspectName(), STATUS_ASPECT_NAME);
    assertEquals(mirrored.getAspect(Status.class).isRemoved(), Boolean.valueOf(expectedRemoved));
    // The snapshot's own marker is not carried over; the write is rejected with it.
    assertFalse(VersionSnapshotMarker.hasMarker(mirrored.getSystemMetadata()));
    assertNull(VersionSnapshotMarker.headOf(mirrored.getSystemMetadata()));
  }

  @Test
  public void creatingASnapshotWritesNothingToItsColumns() {
    storeSnapshotWithOneColumnCopy();

    assertEquals(
        applyToSnapshot(STATUS_ASPECT_NAME, null, new Status().setRemoved(false)), List.of());
    assertEquals(
        applyToSnapshot(SCHEMA_METADATA_ASPECT_NAME, null, getTestSchemaMetadata()), List.of());
  }
}
