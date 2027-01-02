package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.ASPECT_LATEST_VERSION;
import static com.linkedin.metadata.Constants.DATAHUB_POLICY_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.plugins.auth.authorization.Authorizer;
import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringArrayMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.validation.RetiredEntityReferenceValidator;
import com.linkedin.metadata.aspect.validation.RetiredEntityTypeNameValidator;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.PropertyCardinality;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Writes through {@link EntityServiceImpl}, which every API calls, to an H2 store: once an entity
 * type is retired, a write keeps or removes the stored references to it and can't add one. The data
 * a test starts from is written with the pre-commit validators off, or stored as a row when it
 * holds a urn of the retired type, as it was written before the retirement.
 */
public class RetiredReferenceWriteTest {

  private static final AuditStamp AUDIT_STAMP = AuditStampUtils.createDefaultAuditStamp();
  private static final Urn DATASET = UrnUtils.getUrn(DATASET_URN);
  private static final Urn POLICY = UrnUtils.getUrn("urn:li:dataHubPolicy:retired-references");
  private static final String USER = "urn:li:corpuser:datahub";

  /** A urn-typed structured property allowing both retired types and users. */
  private static final Urn PROPERTY = UrnUtils.getUrn("urn:li:structuredProperty:references");

  /** A second retired type, for additions next to a stored one. */
  private static final String OTHER_RETIRED_TYPE = "otherThing";

  private static final RetiredNames TOMBSTONE =
      RetiredNamesForTests.TOMBSTONE.merge(
          RetiredNames.of(
              new Retired(List.of(new RetiredEntity(OTHER_RETIRED_TYPE, false)), List.of()),
              TombstoneOrigin.CORE));

  private static final List<String> WRITES =
      List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "PATCH");

  private final List<AspectPayloadValidator> validators =
      List.of(
          new RetiredEntityReferenceValidator()
              .setConfig(
                  AspectPluginConfig.builder()
                      .className(RetiredEntityReferenceValidator.class.getName())
                      .enabled(true)
                      .supportedOperations(WRITES)
                      .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                      .build()),
          new RetiredEntityTypeNameValidator()
              .setConfig(
                  AspectPluginConfig.builder()
                      .className(RetiredEntityTypeNameValidator.class.getName())
                      .enabled(true)
                      .supportedOperations(WRITES)
                      .supportedEntityAspectNames(
                          List.of(
                              new AspectPluginConfig.EntityAspectName(
                                  POLICY.getEntityType(), DATAHUB_POLICY_INFO_ASPECT_NAME)))
                      .build()));

  private EbeanAspectDao aspectDao;
  private EntityServiceImpl entityService;
  private EntityRegistry registry;
  private OperationContext opContext;

  /** Writes come in as API requests do: a rejected one fails the request. */
  private OperationContext requestContext;

  @BeforeMethod
  public void setup() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    Database server =
        EbeanTestUtils.createTestServer(RetiredReferenceWriteTest.class.getSimpleName());
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(server),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(server));
    entityService =
        new EntityServiceImpl(
            aspectDao,
            mock(EventProducer.class),
            new PreProcessHooks(),
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false),
            mock(MetricUtils.class));
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));

    registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(TOMBSTONE).when(registry).getRetiredNames();
    doReturn(List.of()).when(registry).getAllAspectPayloadValidators();
    opContext =
        TestOperationContexts.systemContext(
            null,
            null,
            null,
            () -> registry,
            () ->
                RetrieverContext.builder()
                    .aspectRetriever(
                        EntityServiceAspectRetriever.builder()
                            .entityService(entityService)
                            .entityRegistry(registry)
                            .build())
                    .cachingAspectRetriever(
                        TestOperationContexts.emptyActiveUsersAspectRetriever(() -> registry))
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(SearchRetriever.EMPTY)
                    .build(),
            null,
            context ->
                ((EntityServiceAspectRetriever) context.getAspectRetriever())
                    .setSystemOperationContext(context),
            null);
    requestContext =
        opContext.asSession(
            RequestContext.TEST, Authorizer.EMPTY, TestOperationContexts.TEST_USER_AUTH);
  }

  @AfterMethod
  public void cleanup() {
    UnknownDataHandlingsForTests.reset();
    EbeanTestUtils.shutdownDatabaseFromAspectDao(aspectDao);
  }

  @Test
  public void testStrictWriteKeepsAndRemovesStoredReferencesButCannotAddOne() {
    storeRaw(DATASET, OWNERSHIP_ASPECT_NAME, ownership(USER, RETIRED_ENTITY_URN));
    turnValidatorsOn();

    write(
        upsert(
            DATASET,
            OWNERSHIP_ASPECT_NAME,
            ownership(USER, RETIRED_ENTITY_URN, "urn:li:corpuser:b")));
    assertEquals(owners().size(), 3);

    String added = "urn:li:" + OTHER_RETIRED_TYPE + ":x";
    ValidationException e =
        expectThrows(
            ValidationException.class,
            () ->
                write(
                    upsert(
                        DATASET,
                        OWNERSHIP_ASPECT_NAME,
                        ownership(USER, RETIRED_ENTITY_URN, added))));
    assertTrue(e.getMessage().contains(added), e.getMessage());
    // Named as retired, not as a type this version doesn't know.
    assertTrue(e.getMessage().contains("retired"), e.getMessage());
    assertEquals(owners().size(), 3);

    // A write that leaves the stored reference out keeps it: only the cleanup, writing with
    // withRetiredReferenceRemoval(), removes it.
    write(upsert(DATASET, OWNERSHIP_ASPECT_NAME, ownership(USER)));
    assertEquals(owners().size(), 2);
  }

  @Test
  public void testTolerantWriteKeepsStoredReferencesButCannotAddOne() {
    storeRaw(DATASET, OWNERSHIP_ASPECT_NAME, ownership(USER, RETIRED_ENTITY_URN));
    turnValidatorsOn();
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    write(
        upsert(
            DATASET,
            OWNERSHIP_ASPECT_NAME,
            ownership(USER, RETIRED_ENTITY_URN, "urn:li:corpuser:b")));
    assertEquals(owners().size(), 3);

    ValidationException e =
        expectThrows(
            ValidationException.class,
            () ->
                write(
                    upsert(
                        DATASET,
                        OWNERSHIP_ASPECT_NAME,
                        ownership(
                            USER, RETIRED_ENTITY_URN, "urn:li:" + OTHER_RETIRED_TYPE + ":x"))));
    assertTrue(e.getMessage().contains("retired"), e.getMessage());
    assertEquals(owners().size(), 3);
  }

  /** Patches are checked as applied, including index-addressed and append ops on criteria. */
  @Test
  public void testPolicyPatches() {
    write(upsert(POLICY, DATAHUB_POLICY_INFO_ASPECT_NAME, policy("dataset", RETIRED_ENTITY_TYPE)));
    turnValidatorsOn();

    // A patch of another field, and one that rewrites the criterion keeping its stored type.
    write(
        patch(
            POLICY,
            DATAHUB_POLICY_INFO_ASPECT_NAME,
            Json.createPatchBuilder().replace("/description", "updated").build()));
    write(
        patch(
            POLICY,
            DATAHUB_POLICY_INFO_ASPECT_NAME,
            Json.createPatchBuilder()
                .replace(
                    "/resources/filter/criteria/0",
                    Json.createObjectBuilder()
                        .add("field", "TYPE")
                        .add("values", Json.createArrayBuilder().add(RETIRED_ENTITY_TYPE))
                        .add("condition", "EQUALS")
                        .build())
                .build()));

    for (JsonPatch adding :
        List.of(
            Json.createPatchBuilder()
                .add("/resources/filter/criteria/0/values/-", OTHER_RETIRED_TYPE)
                .build(),
            Json.createPatchBuilder()
                .add(
                    "/resources/filter/criteria/-",
                    Json.createObjectBuilder()
                        .add("field", "URN")
                        .add("values", Json.createArrayBuilder().add(RETIRED_ENTITY_URN))
                        .add("condition", "EQUALS")
                        .build())
                .build(),
            Json.createPatchBuilder()
                .add(
                    "/resources/privilegeConstraints",
                    Json.createObjectBuilder()
                        .add(
                            "criteria",
                            Json.createArrayBuilder()
                                .add(
                                    Json.createObjectBuilder()
                                        .add("field", "TYPE")
                                        .add(
                                            "values",
                                            Json.createArrayBuilder().add(RETIRED_ENTITY_TYPE))
                                        .add("condition", "EQUALS")))
                        .build())
                .build())) {
      expectThrows(
          ValidationException.class,
          () -> write(patch(POLICY, DATAHUB_POLICY_INFO_ASPECT_NAME, adding)));
    }

    DataHubPolicyInfo stored = storedPolicy();
    assertEquals(stored.getDescription(), "updated");
    assertEquals(stored.getResources().getFilter().getCriteria().size(), 1);
    assertEquals(
        stored.getResources().getFilter().getCriteria().get(0).getValues(),
        new StringArray(RETIRED_ENTITY_TYPE));
    assertFalse(stored.getResources().hasPrivilegeConstraints());
  }

  /**
   * A urn-typed structured property's values reference entities too. Its definition, read from the
   * store, says so: a patch is checked as applied, keeping a stored value and adding another.
   */
  @Test
  public void testStructuredPropertyValues() {
    write(upsert(PROPERTY, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, urnProperty()));
    write(upsert(DATASET, STRUCTURED_PROPERTIES_ASPECT_NAME, properties(RETIRED_ENTITY_URN)));
    turnValidatorsOn();

    write(addValuePatch(USER));
    assertEquals(propertyValues(), List.of(RETIRED_ENTITY_URN, USER));

    String added = "urn:li:" + OTHER_RETIRED_TYPE + ":x";
    ValidationException e =
        expectThrows(ValidationException.class, () -> write(addValuePatch(added)));
    assertTrue(e.getMessage().contains(added), e.getMessage());
    expectThrows(
        ValidationException.class,
        () ->
            write(
                upsert(
                    DATASET,
                    STRUCTURED_PROPERTIES_ASPECT_NAME,
                    properties(RETIRED_ENTITY_URN, USER, added))));
    assertEquals(propertyValues(), List.of(RETIRED_ENTITY_URN, USER));

    // A read hides the stored value, so a write that leaves it out keeps it.
    write(upsert(DATASET, STRUCTURED_PROPERTIES_ASPECT_NAME, properties(USER)));
    assertEquals(propertyValues(), List.of(RETIRED_ENTITY_URN, USER));

    // Only the cleanup, writing with withRetiredReferenceRemoval(), removes it.
    entityService.ingestProposal(
        opContext.withRetiredReferenceRemoval(),
        AspectsBatchImpl.builder()
            .mcps(
                List.of(upsert(DATASET, STRUCTURED_PROPERTIES_ASPECT_NAME, properties(USER))),
                AUDIT_STAMP,
                opContext.getRetrieverContext())
            .failsOnRejection(true)
            .build(opContext),
        false);
    assertEquals(propertyValues(), List.of(USER));
  }

  /** A value is a reference whatever the case of its entity type, as the registry's names are. */
  @Test
  public void testStructuredPropertyValueTypeCaseIgnored() {
    write(upsert(PROPERTY, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, urnProperty()));
    write(upsert(DATASET, STRUCTURED_PROPERTIES_ASPECT_NAME, properties(USER)));
    turnValidatorsOn();

    String added = "urn:li:" + OTHER_RETIRED_TYPE.toLowerCase(Locale.ROOT) + ":x";
    expectThrows(ValidationException.class, () -> write(addValuePatch(added)));
    assertEquals(propertyValues(), List.of(USER));
  }

  /** With nothing retired, the write path behaves as before. */
  @Test
  public void testNothingRetiredParity() {
    doReturn(RetiredNames.EMPTY).when(registry).getRetiredNames();
    turnValidatorsOn();

    ValidationException e =
        expectThrows(
            ValidationException.class,
            () ->
                write(upsert(DATASET, OWNERSHIP_ASPECT_NAME, ownership(USER, RETIRED_ENTITY_URN))));
    assertTrue(e.getMessage().contains(RETIRED_ENTITY_URN), e.getMessage());

    write(upsert(POLICY, DATAHUB_POLICY_INFO_ASPECT_NAME, policy(RETIRED_ENTITY_TYPE)));
    assertEquals(
        storedPolicy().getResources().getFilter().getCriteria().get(0).getValues(),
        new StringArray(RETIRED_ENTITY_TYPE));
  }

  private void turnValidatorsOn() {
    doReturn(validators).when(registry).getAllAspectPayloadValidators();
  }

  private void write(MetadataChangeProposal mcp) {
    entityService.ingestProposal(
        requestContext,
        AspectsBatchImpl.builder()
            .mcps(List.of(mcp), AUDIT_STAMP, requestContext.getRetrieverContext())
            .failsOnRejection(true)
            .build(requestContext),
        false);
  }

  /** The stored row, not a read: a read under tolerance strips urns of unregistered types. */
  private OwnerArray owners() {
    return stored(DATASET, OWNERSHIP_ASPECT_NAME, Ownership.class).getOwners();
  }

  private DataHubPolicyInfo storedPolicy() {
    return stored(POLICY, DATAHUB_POLICY_INFO_ASPECT_NAME, DataHubPolicyInfo.class);
  }

  /**
   * Stores a row as a release before the retirement wrote it, bypassing the write path: with the
   * type retired, that path treats a urn of the type as unknown and won't add it.
   */
  private void storeRaw(Urn urn, String aspectName, RecordTemplate aspect) {
    EntityAspect row =
        EntityAspect.builder()
            .urn(urn.toString())
            .aspect(aspectName)
            .version(ASPECT_LATEST_VERSION)
            .metadata(RecordUtils.toJsonString(aspect))
            .systemMetadata(
                RecordUtils.toJsonString(
                    SystemMetadataUtils.createDefaultSystemMetadata().setVersion("1")))
            .createdBy(USER)
            .createdOn(new Timestamp(AUDIT_STAMP.getTime()))
            .build();
    aspectDao.insertAspect(
        opContext,
        null,
        EntityAspect.EntitySystemAspect.builder().forUpdate(row, registry),
        ASPECT_LATEST_VERSION);
  }

  private <T extends RecordTemplate> T stored(Urn urn, String aspectName, Class<T> type) {
    EntityAspect row =
        aspectDao.getAspect(opContext, urn.toString(), aspectName, ASPECT_LATEST_VERSION);
    return RecordUtils.toRecordTemplate(type, row.getMetadata());
  }

  private static MetadataChangeProposal upsert(Urn urn, String aspectName, RecordTemplate aspect) {
    return new MetadataChangeProposal()
        .setEntityUrn(urn)
        .setEntityType(urn.getEntityType())
        .setAspectName(aspectName)
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(aspect));
  }

  private static MetadataChangeProposal patch(Urn urn, String aspectName, JsonPatch patch) {
    return new MetadataChangeProposal()
        .setEntityUrn(urn)
        .setEntityType(urn.getEntityType())
        .setAspectName(aspectName)
        .setChangeType(ChangeType.PATCH)
        .setAspect(GenericRecordUtils.serializePatch(patch));
  }

  private List<String> propertyValues() {
    return stored(DATASET, STRUCTURED_PROPERTIES_ASPECT_NAME, StructuredProperties.class)
        .getProperties()
        .get(0)
        .getValues()
        .stream()
        .map(PrimitivePropertyValue::getString)
        .toList();
  }

  private static MetadataChangeProposal addValuePatch(String value) {
    return patch(
        DATASET,
        STRUCTURED_PROPERTIES_ASPECT_NAME,
        Json.createPatchBuilder()
            .add(
                "/properties/" + PROPERTY + "/values/-",
                Json.createObjectBuilder().add("string", value).build())
            .build());
  }

  private static StructuredPropertyDefinition urnProperty() {
    return new StructuredPropertyDefinition()
        .setQualifiedName(PROPERTY.getId())
        .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.urn"))
        .setTypeQualifier(
            new StringArrayMap(
                Map.of(
                    "allowedTypes",
                    new StringArray(
                        "urn:li:entityType:datahub." + RETIRED_ENTITY_TYPE,
                        "urn:li:entityType:datahub." + OTHER_RETIRED_TYPE,
                        "urn:li:entityType:datahub.corpuser"))))
        .setCardinality(PropertyCardinality.MULTIPLE)
        .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")));
  }

  private static StructuredProperties properties(String... values) {
    return new StructuredProperties()
        .setProperties(
            new StructuredPropertyValueAssignmentArray(
                new StructuredPropertyValueAssignment()
                    .setPropertyUrn(PROPERTY)
                    .setValues(
                        new PrimitivePropertyValueArray(
                            Arrays.stream(values).map(PrimitivePropertyValue::create).toList()))));
  }

  private static Ownership ownership(String... owners) {
    OwnerArray array = new OwnerArray();
    for (String owner : owners) {
      array.add(new Owner().setOwner(UrnUtils.getUrn(owner)).setType(OwnershipType.DATAOWNER));
    }
    return new Ownership().setOwners(array);
  }

  private static DataHubPolicyInfo policy(String... types) {
    return new DataHubPolicyInfo()
        .setActors(new DataHubActorFilter())
        .setEditable(true)
        .setDescription("Test Policy")
        .setDisplayName("Test Policy")
        .setLastUpdatedTimestamp(123L)
        .setPrivileges(new StringArray("EDIT_ENTITY"))
        .setState("ACTIVE")
        .setType("METADATA")
        .setResources(
            new DataHubResourceFilter()
                .setFilter(
                    new PolicyMatchFilter()
                        .setCriteria(
                            new PolicyMatchCriterionArray(
                                new PolicyMatchCriterion()
                                    .setField("TYPE")
                                    .setValues(new StringArray(List.of(types)))
                                    .setCondition(PolicyMatchCondition.EQUALS)))));
  }
}
