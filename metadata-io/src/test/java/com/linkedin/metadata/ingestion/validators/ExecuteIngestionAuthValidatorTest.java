package com.linkedin.metadata.ingestion.validators;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.AssertJUnit.assertTrue;

import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.authorization.EntitySpec;
import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.execution.ExecutionRequestInput;
import com.linkedin.execution.ExecutionRequestSource;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.ingestion.validation.ExecuteIngestionAuthValidator;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import java.net.URISyntaxException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ExecuteIngestionAuthValidatorTest {

  private static final Urn EXECUTION_REQUEST_URN;
  private static final Urn INGESTION_SOURCE_URN;
  private static final String INGESTION_SOURCE_URN_STRING = "urn:li:dataHubIngestionSource:test";
  private static final String EXECUTION_REQUEST_URN_STRING = "urn:li:dataHubExecutionRequest:test";

  private ExecuteIngestionAuthValidator validator;

  @Mock private RetrieverContext mockRetrieverContext;

  @Mock private AuthorizationSession mockSession = Mockito.mock(AuthorizationSession.class);

  @Mock private AspectRetriever mockAspectRetriever;

  private EntityRegistry entityRegistry;

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);
    entityRegistry = new TestEntityRegistry();
    validator = new ExecuteIngestionAuthValidator();
    validator.setConfig(TEST_PLUGIN_CONFIG);
    when(mockRetrieverContext.getAspectRetriever()).thenReturn(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
  }

  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(ExecuteIngestionAuthValidator.class.getName())
          .enabled(true)
          .supportedOperations(List.of("CREATE", "PATCH", "UPSERT", "CREATE_ENTITY"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(EXECUTION_REQUEST_ENTITY_NAME)
                      .aspectName(EXECUTION_REQUEST_INPUT_ASPECT_NAME)
                      .build()))
          .build();

  static {
    try {
      EXECUTION_REQUEST_URN = Urn.createFromString(EXECUTION_REQUEST_URN_STRING);
      INGESTION_SOURCE_URN = Urn.createFromString(INGESTION_SOURCE_URN_STRING);
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }

  // A forceGenericPatch PATCH can create executionRequestInput from scratch; the source it names
  // must still be checked, whether the PATCH arrives as a PatchItemImpl or a ProposedItem.
  @DataProvider(name = "patchItemShapes")
  public Object[][] patchItemShapes() {
    return new Object[][] {{true}, {false}};
  }

  @Test(dataProvider = "patchItemShapes")
  public void testPatchCreatingRequestIsDeniedWithoutExecute(boolean alternateValidation) {
    AuthorizationResult deny = Mockito.mock(AuthorizationResult.class);
    Mockito.when(deny.getType()).thenReturn(AuthorizationResult.Type.DENY);
    when(mockSession.authorize(any(), any(), anyCollection())).thenReturn(deny);

    BatchItem item =
        patchItem(
            alternateValidation,
            addOp("/task", "RUN_INGEST"),
            addOp("/args", Map.of()),
            addOp("/executorId", "default"),
            addOp("/requestedAt", 0),
            addOp(
                "/source",
                Map.of(
                    "type",
                    "MANUAL_INGESTION_SOURCE",
                    "ingestionSource",
                    INGESTION_SOURCE_URN_STRING)));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(item), mockRetrieverContext, mockSession)
            .count(),
        1);
    // The denial must come from checking the source the patch names, not from failing to resolve.
    Mockito.verify(mockSession, Mockito.atLeastOnce())
        .authorize(
            any(),
            eq(new EntitySpec("dataHubIngestionSource", INGESTION_SOURCE_URN_STRING)),
            anyCollection());
  }

  // executionRequestInput has fields besides source, so a PATCH of one of them on an existing
  // request must still authorize the source the stored aspect names. Dropping the stored read
  // would leave the proposal sourceless and skip the check entirely.
  @Test(dataProvider = "patchItemShapes")
  public void testPatchOnStoredRequestChecksStoredSource(boolean alternateValidation) {
    AuthorizationResult deny = Mockito.mock(AuthorizationResult.class);
    Mockito.when(deny.getType()).thenReturn(AuthorizationResult.Type.DENY);
    when(mockSession.authorize(any(), any(), anyCollection())).thenReturn(deny);

    ExecutionRequestInput stored = new ExecutionRequestInput();
    stored.setTask("RUN_INGEST");
    stored.setArgs(new StringMap());
    stored.setExecutorId("default");
    stored.setRequestedAt(0L);
    stored.setSource(
        new ExecutionRequestSource()
            .setType("MANUAL_INGESTION_SOURCE")
            .setIngestionSource(INGESTION_SOURCE_URN));
    when(mockAspectRetriever.getLatestAspectObjects(
            any(),
            eq(Set.of(EXECUTION_REQUEST_URN)),
            eq(Set.of(EXECUTION_REQUEST_INPUT_ASPECT_NAME))))
        .thenReturn(
            Map.of(
                EXECUTION_REQUEST_URN,
                Map.of(EXECUTION_REQUEST_INPUT_ASPECT_NAME, new Aspect(stored.data()))));

    // Patches args only; source comes from the stored aspect.
    BatchItem item =
        patchItem(alternateValidation, addOp("/args", Map.of("recipe", "{\"source\":{}}")));

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(item), mockRetrieverContext, mockSession)
            .count(),
        1);
    Mockito.verify(mockSession, Mockito.atLeastOnce())
        .authorize(
            any(),
            eq(new EntitySpec("dataHubIngestionSource", INGESTION_SOURCE_URN_STRING)),
            anyCollection());
  }

  private BatchItem patchItem(boolean alternateValidation, GenericJsonPatch.PatchOp... ops) {
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(EXECUTION_REQUEST_URN)
            .setEntityType(EXECUTION_REQUEST_ENTITY_NAME)
            .setAspectName(EXECUTION_REQUEST_INPUT_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(
                GenericRecordUtils.serializePatch(
                    GenericJsonPatch.builder().patch(List.of(ops)).forceGenericPatch(true).build(),
                    new ObjectMapper()));
    return alternateValidation
        ? ProposedItem.builder()
            .build(mcp, AuditStampUtils.createDefaultAuditStamp(), entityRegistry)
        : PatchItemImpl.builder()
            .build(mcp, AuditStampUtils.createDefaultAuditStamp(), entityRegistry);
  }

  private static GenericJsonPatch.PatchOp addOp(String path, Object value) {
    GenericJsonPatch.PatchOp op = new GenericJsonPatch.PatchOp();
    op.setOp("add");
    op.setPath(path);
    op.setValue(value);
    return op;
  }

  private static GenericJsonPatch.PatchOp removeOp(String path) {
    GenericJsonPatch.PatchOp op = new GenericJsonPatch.PatchOp();
    op.setOp("remove");
    op.setPath(path);
    return op;
  }

  private static GenericJsonPatch.PatchOp replaceOp(String path, Object value) {
    GenericJsonPatch.PatchOp op = new GenericJsonPatch.PatchOp();
    op.setOp("replace");
    op.setPath(path);
    op.setValue(value);
    return op;
  }

  private void grant(String... privileges) {
    Set<String> allowed = Set.of(privileges);
    AuthorizationResult allowResult = Mockito.mock(AuthorizationResult.class);
    when(allowResult.getType()).thenReturn(AuthorizationResult.Type.ALLOW);
    AuthorizationResult denyResult = Mockito.mock(AuthorizationResult.class);
    when(denyResult.getType()).thenReturn(AuthorizationResult.Type.DENY);
    Mockito.doAnswer(
            inv -> {
              String privilege = inv.getArgument(0, String.class);
              return privilege != null && allowed.contains(privilege) ? allowResult : denyResult;
            })
        .when(mockSession)
        .authorize(any(), any(), anyCollection());
  }

  private ChangeMCP inputItem(ChangeType changeType, ExecutionRequestInput input) {
    return TestMCP.builder()
        .changeType(changeType)
        .urn(EXECUTION_REQUEST_URN)
        .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
        .aspectSpec(
            entityRegistry
                .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
        .recordTemplate(input)
        .build();
  }

  private static ExecutionRequestInput sourcelessInput(String task, String executorId) {
    ExecutionRequestInput input = new ExecutionRequestInput();
    input.setTask(task);
    input.setArgs(new StringMap());
    input.setExecutorId(executorId);
    input.setRequestedAt(0L);
    input.setSource(new ExecutionRequestSource().setType("MANUAL_INGESTION_SOURCE"));
    return input;
  }

  private void stubStoredInput(ExecutionRequestInput stored) {
    when(mockAspectRetriever.getLatestAspectObjects(
            any(),
            eq(Set.of(EXECUTION_REQUEST_URN)),
            eq(Set.of(EXECUTION_REQUEST_INPUT_ASPECT_NAME))))
        .thenReturn(
            Map.of(
                EXECUTION_REQUEST_URN,
                Map.of(EXECUTION_REQUEST_INPUT_ASPECT_NAME, new Aspect(stored.data()))));
  }

  @DataProvider(name = "recipeTaskNames")
  public Object[][] recipeTaskNames() {
    return new Object[][] {{"RUN_INGEST"}, {"TEST_CONNECTION"}, {"PROBE_SOURCE"}};
  }

  @Test(dataProvider = "recipeTaskNames")
  public void testSourcelessRecipeTaskDeniedWithCreateAndEdit(String task) {
    grant("CREATE_ENTITY", "EDIT_ENTITY");

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(inputItem(ChangeType.UPSERT, sourcelessInput(task, "default"))),
                mockRetrieverContext,
                mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));
  }

  @Test(dataProvider = "recipeTaskNames")
  public void testSourcelessRecipeTaskDeniedWithEditAndDelete(String task) {
    grant("EDIT_ENTITY", "DELETE_ENTITY");

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(inputItem(ChangeType.UPSERT, sourcelessInput(task, "default"))),
                mockRetrieverContext,
                mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));
  }

  @Test(dataProvider = "recipeTaskNames")
  public void testSourcelessRecipeTaskAllowedWithManageIngestion(String task) {
    grant("MANAGE_INGESTION");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(inputItem(ChangeType.UPSERT, sourcelessInput(task, "default"))),
                mockRetrieverContext,
                mockSession)
            .count(),
        0);
    Mockito.verify(mockSession).authorize(eq("MANAGE_INGESTION"), isNull(), anyCollection());
  }

  @Test
  public void testNonIngestionSourceUrnDenied() throws URISyntaxException {
    grant("EXECUTE_ENTITY", "MANAGE_STRUCTURED_PROPERTIES");

    ExecutionRequestInput input = sourcelessInput("RUN_INGEST", "default");
    input.setSource(
        new ExecutionRequestSource()
            .setType("MANUAL_INGESTION_SOURCE")
            .setIngestionSource(Urn.createFromString("urn:li:structuredProperty:test")));

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(inputItem(ChangeType.UPSERT, input)),
                mockRetrieverContext,
                mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Ingestion source must be a dataHubIngestionSource URN"));
  }

  @Test(dataProvider = "patchItemShapes")
  public void testPatchCreatingSourcelessRecipeRequestDenied(boolean alternateValidation) {
    grant("CREATE_ENTITY", "EDIT_ENTITY");

    BatchItem item =
        patchItem(
            alternateValidation,
            addOp("/task", "RUN_INGEST"),
            addOp("/args", Map.of()),
            addOp("/executorId", "default"),
            addOp("/requestedAt", 0),
            addOp("/source", Map.of("type", "MANUAL_INGESTION_SOURCE")));

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(item), mockRetrieverContext, mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));
  }

  @Test(dataProvider = "patchItemShapes")
  public void testPatchRemovingIngestionSourceFromStoredRunIngestDenied(
      boolean alternateValidation) {
    grant("EXECUTE_ENTITY");

    ExecutionRequestInput stored = sourcelessInput("RUN_INGEST", "default");
    stored.getSource().setIngestionSource(INGESTION_SOURCE_URN);
    stubStoredInput(stored);

    BatchItem item = patchItem(alternateValidation, removeOp("/source/ingestionSource"));

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(item), mockRetrieverContext, mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));
  }

  @Test(dataProvider = "patchItemShapes")
  public void testPatchChangingStoredSourcelessTaskToRunIngestDenied(boolean alternateValidation) {
    grant("CREATE_ENTITY", "EDIT_ENTITY");

    stubStoredInput(sourcelessInput("RUN_TASK", "default"));

    BatchItem item = patchItem(alternateValidation, replaceOp("/task", "RUN_INGEST"));

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(item), mockRetrieverContext, mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));
  }

  @Test(dataProvider = "patchItemShapes")
  public void testSameBatchUpsertThenPatchRemovingSourceDenied(boolean alternateValidation) {
    grant("EXECUTE_ENTITY");

    // Pre-existing DB aspect has a non-recipe task; if the validator does not update its stored
    // map after the UPSERT, the PATCH resolves against the stale RUN_TASK aspect and passes.
    ExecutionRequestInput stored = sourcelessInput("RUN_TASK", "default");
    stored.getSource().setIngestionSource(INGESTION_SOURCE_URN);
    stubStoredInput(stored);

    ExecutionRequestInput upsertInput = sourcelessInput("RUN_INGEST", "default");
    upsertInput.getSource().setIngestionSource(INGESTION_SOURCE_URN);

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                List.of(
                    inputItem(ChangeType.UPSERT, upsertInput),
                    patchItem(alternateValidation, removeOp("/source/ingestionSource"))),
                mockRetrieverContext,
                mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));
  }

  @Test
  public void testPreCommitSourcelessRecipeAuthorization() {
    ChangeMCP item = inputItem(ChangeType.UPSERT, sourcelessInput("RUN_INGEST", "default"));

    grant("EDIT_ENTITY", "DELETE_ENTITY");
    List<AspectValidationException> denied =
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY, List.of(item), mockRetrieverContext, mockSession)
            .collect(Collectors.toList());
    assertEquals(denied.size(), 1);
    assertTrue(
        denied
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));

    grant("MANAGE_INGESTION");
    assertEquals(
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY, List.of(item), mockRetrieverContext, mockSession)
            .count(),
        0);

    assertEquals(
        validator
            .validatePreCommit(
                OperationFingerprint.EMPTY, List.of(item), mockRetrieverContext, null)
            .count(),
        0);
  }

  @Test
  public void testCliExecutorIdDoesNotBypassSourcelessRecipeRule() {
    grant("CREATE_ENTITY", "EDIT_ENTITY");

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    inputItem(ChangeType.UPSERT, sourcelessInput("RUN_INGEST", "__datahub_cli_"))),
                mockRetrieverContext,
                mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1);
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to run ingestion without an Ingestion source"));
  }

  @Test
  public void testSourcelessNonRecipeTaskUnaffected() {
    grant("CREATE_ENTITY", "EDIT_ENTITY");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(inputItem(ChangeType.UPSERT, sourcelessInput("RUN_TASK", "default"))),
                mockRetrieverContext,
                mockSession)
            .count(),
        0);
  }

  @Test
  public void testAllowed() {
    Set<String> allowedPrivileges = Set.of("MANAGE_INGESTION", "EXECUTE_ENTITY");
    final ExecutionRequestInput executionRequestInput = new ExecutionRequestInput();
    executionRequestInput.setSource(
        new ExecutionRequestSource().setIngestionSource(INGESTION_SOURCE_URN));

    AuthorizationResult result = Mockito.mock(AuthorizationResult.class);
    Mockito.when(result.getType()).thenReturn(AuthorizationResult.Type.ALLOW);
    when(mockSession.authorize(
            argThat(allowedPrivileges::contains),
            eq(new EntitySpec("dataHubIngestionSource", INGESTION_SOURCE_URN_STRING)),
            anyCollection()))
        .thenReturn(result);

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(EXECUTION_REQUEST_URN)
                        .entitySpec(
                            entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                                .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
                        .recordTemplate(executionRequestInput)
                        .build(),
                    TestMCP.builder()
                        .changeType(ChangeType.CREATE)
                        .urn(EXECUTION_REQUEST_URN)
                        .entitySpec(
                            entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                                .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
                        .recordTemplate(executionRequestInput)
                        .build()),
                mockRetrieverContext,
                mockSession)
            .count(),
        0,
        "Expected Execution Request to be allowed when the user has execute permission on the Ingestion source");
  }

  @Test
  public void testDenied() {
    Set<String> allowedPrivileges = Set.of("MANAGE_INGESTION", "EXECUTE_ENTITY");
    final ExecutionRequestInput executionRequestInput = new ExecutionRequestInput();
    executionRequestInput.setSource(
        new ExecutionRequestSource().setIngestionSource(INGESTION_SOURCE_URN));

    AuthorizationResult result = Mockito.mock(AuthorizationResult.class);
    Mockito.when(result.getType()).thenReturn(AuthorizationResult.Type.DENY);
    when(mockSession.authorize(
            argThat(allowedPrivileges::contains),
            argThat(
                entity ->
                    entity.equals(
                        new EntitySpec("dataHubIngestionSource", INGESTION_SOURCE_URN_STRING))),
            anyCollection()))
        .thenReturn(result);

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(EXECUTION_REQUEST_URN)
                        .entitySpec(
                            entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                                .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
                        .recordTemplate(executionRequestInput)
                        .build(),
                    TestMCP.builder()
                        .changeType(ChangeType.CREATE)
                        .urn(EXECUTION_REQUEST_URN)
                        .entitySpec(
                            entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                                .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
                        .recordTemplate(executionRequestInput)
                        .build()),
                mockRetrieverContext,
                mockSession)
            .count(),
        2,
        "Expected Execution Request to be denied when the user doesn't have the execute permission on the Ingestion source");
  }

  @Test
  public void testNullSession() {
    // Test when session is null
    final ExecutionRequestInput executionRequestInput = new ExecutionRequestInput();
    executionRequestInput.setSource(
        new ExecutionRequestSource().setIngestionSource(INGESTION_SOURCE_URN));

    BatchItem testItem =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(EXECUTION_REQUEST_URN)
            .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                    .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
            .recordTemplate(executionRequestInput)
            .build();

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(testItem), mockRetrieverContext, null)
            .count(),
        0,
        "Expected no exceptions when session is null");
  }

  @Test
  public void testNullIngestionSourceUrn() {
    // Test when ingestion source URN is null
    final ExecutionRequestInput executionRequestInput = new ExecutionRequestInput();
    executionRequestInput.setSource(new ExecutionRequestSource()); // No ingestion source set

    BatchItem testItem =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(EXECUTION_REQUEST_URN)
            .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                    .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
            .recordTemplate(executionRequestInput)
            .build();

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(testItem), mockRetrieverContext, mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 0);
  }

  @Test
  public void testNullExecutionRequestInput() {
    // Test when ExecutionRequestInput is null (no aspect of the correct type)
    BatchItem testItem =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(EXECUTION_REQUEST_URN)
            .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                    .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
            .recordTemplate(null)
            .build();

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY, Set.of(testItem), mockRetrieverContext, mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 0);
  }

  @Test
  public void testEmptyBatchItems() {
    // Test with empty collection of batch items
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Collections.emptySet(),
                mockRetrieverContext,
                mockSession)
            .count(),
        0,
        "Expected no exceptions for empty batch items");
  }

  @Test
  public void testMixedPermissions() {
    // Test with multiple items, some allowed and some denied
    final ExecutionRequestInput allowedInput = new ExecutionRequestInput();
    allowedInput.setSource(new ExecutionRequestSource().setIngestionSource(INGESTION_SOURCE_URN));

    final ExecutionRequestInput deniedInput = new ExecutionRequestInput();
    Urn deniedIngestionSourceUrn;
    try {
      deniedIngestionSourceUrn = Urn.createFromString("urn:li:dataHubIngestionSource:denied");
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
    deniedInput.setSource(
        new ExecutionRequestSource().setIngestionSource(deniedIngestionSourceUrn));

    // Setup authorization results
    AuthorizationResult allowResult = Mockito.mock(AuthorizationResult.class);
    Mockito.when(allowResult.getType()).thenReturn(AuthorizationResult.Type.ALLOW);

    AuthorizationResult denyResult = Mockito.mock(AuthorizationResult.class);
    Mockito.when(denyResult.getType()).thenReturn(AuthorizationResult.Type.DENY);

    when(mockSession.authorize(
            any(String.class),
            eq(new EntitySpec("dataHubIngestionSource", INGESTION_SOURCE_URN_STRING)),
            anyCollection()))
        .thenReturn(allowResult);

    when(mockSession.authorize(
            any(String.class),
            eq(new EntitySpec("dataHubIngestionSource", "urn:li:dataHubIngestionSource:denied")),
            anyCollection()))
        .thenReturn(denyResult);

    BatchItem allowedItem =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(EXECUTION_REQUEST_URN)
            .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                    .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
            .recordTemplate(allowedInput)
            .build();

    BatchItem deniedItem =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(EXECUTION_REQUEST_URN)
            .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                    .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
            .recordTemplate(deniedInput)
            .build();

    List<AspectValidationException> exceptions =
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(allowedItem, deniedItem),
                mockRetrieverContext,
                mockSession)
            .collect(Collectors.toList());

    assertEquals(exceptions.size(), 1, "Expected only one denied item");
    assertTrue(
        exceptions
            .get(0)
            .getMessage()
            .contains("Doesn't have permissions to execute this Ingestion"));
  }

  @Test
  public void testMultipleItemsAllDenied() {
    // Test with multiple items that are all denied
    final ExecutionRequestInput input1 = new ExecutionRequestInput();
    final ExecutionRequestInput input2 = new ExecutionRequestInput();

    try {
      Urn deniedUrn1 = Urn.createFromString("urn:li:dataHubIngestionSource:denied1");
      Urn deniedUrn2 = Urn.createFromString("urn:li:dataHubIngestionSource:denied2");

      input1.setSource(new ExecutionRequestSource().setIngestionSource(deniedUrn1));
      input2.setSource(new ExecutionRequestSource().setIngestionSource(deniedUrn2));

      AuthorizationResult denyResult = Mockito.mock(AuthorizationResult.class);
      Mockito.when(denyResult.getType()).thenReturn(AuthorizationResult.Type.DENY);

      when(mockSession.authorize(any(String.class), any(EntitySpec.class), anyCollection()))
          .thenReturn(denyResult);

      BatchItem item1 =
          TestMCP.builder()
              .changeType(ChangeType.UPSERT)
              .urn(EXECUTION_REQUEST_URN)
              .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_URN.getEntityType()))
              .aspectSpec(
                  entityRegistry
                      .getEntitySpec(EXECUTION_REQUEST_URN.getEntityType())
                      .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
              .recordTemplate(input1)
              .build();

      BatchItem item2 =
          TestMCP.builder()
              .changeType(ChangeType.CREATE)
              .urn(Urn.createFromString("urn:li:dataHubExecutionRequest:test2"))
              .entitySpec(entityRegistry.getEntitySpec(EXECUTION_REQUEST_ENTITY_NAME))
              .aspectSpec(
                  entityRegistry
                      .getEntitySpec(EXECUTION_REQUEST_ENTITY_NAME)
                      .getAspectSpec(EXECUTION_REQUEST_INPUT_ASPECT_NAME))
              .recordTemplate(input2)
              .build();

      List<AspectValidationException> exceptions =
          validator
              .validateProposed(
                  OperationFingerprint.EMPTY,
                  Set.of(item1, item2),
                  mockRetrieverContext,
                  mockSession)
              .collect(Collectors.toList());

      assertEquals(exceptions.size(), 2, "Expected both items to be denied");
      assertTrue(
          exceptions.stream()
              .allMatch(
                  e ->
                      e.getMessage()
                          .contains("Doesn't have permissions to execute this Ingestion")));
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testConfigGetterSetter() {
    // Test config getter and setter
    AspectPluginConfig newConfig =
        AspectPluginConfig.builder()
            .className("TestClass")
            .enabled(false)
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build();

    validator.setConfig(newConfig);
    assertEquals(validator.getConfig(), newConfig);

    // Test chaining
    ExecuteIngestionAuthValidator chainedValidator =
        new ExecuteIngestionAuthValidator().setConfig(TEST_PLUGIN_CONFIG);
    assertEquals(chainedValidator.getConfig(), TEST_PLUGIN_CONFIG);
  }
}
