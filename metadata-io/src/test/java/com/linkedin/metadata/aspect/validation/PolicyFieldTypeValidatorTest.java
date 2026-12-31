package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import com.linkedin.test.metadata.aspect.batch.TestPatchMCP;
import java.util.List;
import java.util.Set;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class PolicyFieldTypeValidatorTest {

  private static final Urn TEST_POLICY_URN = UrnUtils.getUrn("urn:li:dataHubPolicy:test-policy");

  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(PolicyFieldTypeValidator.class.getName())
          .enabled(true)
          .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "UPDATE", "PATCH"))
          .supportedEntityAspectNames(
              List.of(
                  new AspectPluginConfig.EntityAspectName(
                      POLICY_ENTITY_NAME, DATAHUB_POLICY_INFO_ASPECT_NAME)))
          .build();

  @Mock private RetrieverContext mockRetrieverContext;

  @Mock private AspectRetriever mockAspectRetriever;

  private EntityRegistry entityRegistry;

  private PolicyFieldTypeValidator validator;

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
    MockitoAnnotations.openMocks(this);
    entityRegistry = new TestEntityRegistry();
    validator = new PolicyFieldTypeValidator();
    validator.setConfig(TEST_PLUGIN_CONFIG);
    when(mockRetrieverContext.getAspectRetriever()).thenReturn(mockAspectRetriever);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
  }

  @Test
  public void testValidFieldTypeInFilter() {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithFilter("TYPE", "dataset");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Expected validation to pass for valid field type TYPE");
  }

  @Test
  public void testUnknownFieldTypeAlreadyStoredIsAccepted() {
    // A field type a newer version added (read after a rollback) that the policy already stores
    // doesn't block re-saving the policy; a newly added unknown field type is still rejected.
    DataHubPolicyInfo policyInfo = createPolicyInfoWithFilter("FIELD_FROM_NEWER_BUILD", "x");
    com.linkedin.metadata.aspect.SystemAspect stored =
        mock(com.linkedin.metadata.aspect.SystemAspect.class);
    when(stored.getRecordTemplate()).thenReturn(policyInfo);
    when(mockAspectRetriever.getLatestSystemAspect(
            any(), eq(TEST_POLICY_URN), eq(DATAHUB_POLICY_INFO_ASPECT_NAME)))
        .thenReturn(stored);

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "A field type already stored must not block re-saving the policy");
  }

  @Test
  public void testUnknownFieldTypeStoredElsewhereInThePolicyIsRejected() {
    // Only a value stored at the same criteria field counts; the same string in, e.g., the
    // description doesn't let a new unknown field type through.
    DataHubPolicyInfo storedInfo = createPolicyInfoWithFilter("TYPE", "x");
    storedInfo.setDescription("FIELD_FROM_NEWER_BUILD");
    com.linkedin.metadata.aspect.SystemAspect stored =
        mock(com.linkedin.metadata.aspect.SystemAspect.class);
    when(stored.getRecordTemplate()).thenReturn(storedInfo);
    when(mockAspectRetriever.getLatestSystemAspect(
            any(), eq(TEST_POLICY_URN), eq(DATAHUB_POLICY_INFO_ASPECT_NAME)))
        .thenReturn(stored);
    DataHubPolicyInfo proposed = createPolicyInfoWithFilter("FIELD_FROM_NEWER_BUILD", "x");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(proposed)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1);
  }

  @Test
  public void testValidFieldTypeInPrivilegeConstraints() {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithPrivilegeConstraints("DOMAIN");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Expected validation to pass for valid field type DOMAIN");
  }

  @Test
  public void testInvalidFieldTypeInFilter() {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithFilter("INVALID_FIELD_TYPE", "somevalue");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Expected validation to fail for invalid field type INVALID_FIELD_TYPE");
  }

  @Test
  public void testInvalidFieldTypeInPrivilegeConstraints() {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithPrivilegeConstraints("INVALID_CONSTRAINT");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Expected validation to fail for invalid field type INVALID_CONSTRAINT");
  }

  @Test
  public void testMultipleValidFieldTypes() {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithMultipleFilters("TYPE", "DOMAIN");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Expected validation to pass for multiple valid field types");
  }

  @Test
  public void testMixedValidAndInvalidFieldTypes() {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithMultipleFilters("TYPE", "INVALID_FIELD");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Expected validation to fail when at least one field type is invalid");
  }

  @Test
  public void testDeprecatedFieldTypesStillValid() {
    DataHubPolicyInfo policyInfo =
        createPolicyInfoWithFilter(
            "RESOURCE_URN", "urn:li:dataset:(urn:li:dataPlatform:hive,db.tbl,PROD)");

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Expected validation to pass for deprecated but still valid field type RESOURCE_URN");
  }

  @Test
  public void testPolicyWithoutResources() {
    DataHubPolicyInfo policyInfo = createBasicPolicyInfo();

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Expected validation to pass for policy without resources");
  }

  @Test
  public void testPolicyWithoutFilter() {
    DataHubPolicyInfo policyInfo = createBasicPolicyInfo();
    DataHubResourceFilter resourceFilter = new DataHubResourceFilter();
    resourceFilter.setAllResources(true);
    policyInfo.setResources(resourceFilter);

    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_POLICY_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                        .recordTemplate(policyInfo)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Expected validation to pass for policy without filter");
  }

  private DataHubPolicyInfo createBasicPolicyInfo() {
    return new DataHubPolicyInfo()
        .setActors(new DataHubActorFilter())
        .setEditable(true)
        .setDescription("Test Policy")
        .setDisplayName("Test Policy")
        .setLastUpdatedTimestamp(123L)
        .setPrivileges(new StringArray("EDIT_ENTITY"))
        .setState("ACTIVE")
        .setType("METADATA");
  }

  /** A filter set via patch is validated from the patch's own value at the request stage. */
  @Test
  public void testPatchFilterFieldTypeValidated() {
    String invalidOps =
        "[{\"op\":\"add\",\"path\":\"/resources/filter\",\"value\":"
            + "{\"criteria\":[{\"field\":\"INVALID_FIELD_TYPE\",\"values\":[\"dataset\"],"
            + "\"condition\":\"EQUALS\"}]}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestPatchMCP.of(TEST_POLICY_URN, DATAHUB_POLICY_INFO_ASPECT_NAME, invalidOps)),
                mockRetrieverContext,
                null)
            .count(),
        1,
        "Patch setting an invalid filter field type should fail");

    String validOps =
        "[{\"op\":\"add\",\"path\":\"/resources/filter\",\"value\":"
            + "{\"criteria\":[{\"field\":\"TYPE\",\"values\":[\"dataset\"],"
            + "\"condition\":\"EQUALS\"}]}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_POLICY_URN, DATAHUB_POLICY_INFO_ASPECT_NAME, validOps)),
                mockRetrieverContext,
                null)
            .count(),
        0,
        "Patch setting a valid filter field type should pass");
  }

  /**
   * Index-addressed and append ops on the criteria array carry no object-shaped delta, so the
   * request-stage check cannot see them; the patched policy is checked at pre-commit instead.
   */
  @Test
  public void testIndexedPatchOpsAreNotCheckedAtRequestStage() {
    String ops =
        "[{\"op\":\"replace\",\"path\":\"/resources/filter/criteria/0\",\"value\":"
            + "{\"field\":\"INVALID_FIELD_TYPE\",\"values\":[\"x\"],\"condition\":\"EQUALS\"}},"
            + "{\"op\":\"add\",\"path\":\"/resources/filter/criteria/-\",\"value\":"
            + "{\"field\":\"INVALID_FIELD_TYPE\",\"values\":[\"x\"],\"condition\":\"EQUALS\"}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_POLICY_URN, DATAHUB_POLICY_INFO_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        0);
  }

  @Test
  public void testAppliedPatchIntroducingInvalidFieldTypeRejected() {
    assertEquals(
        preCommitCount(
            appliedPatch(
                createPolicyInfoWithFilter("TYPE", "dataset"),
                createPolicyInfoWithMultipleFilters("TYPE", "INVALID_FIELD_TYPE"))),
        1);
    assertEquals(
        preCommitCount(
            appliedPatch(
                createPolicyInfoWithPrivilegeConstraints("DOMAIN"),
                createPolicyInfoWithPrivilegeConstraints("INVALID_FIELD_TYPE"))),
        1);
  }

  /** An unknown field type the policy already stores must not block an unrelated patch. */
  @Test
  public void testAppliedPatchKeepingStoredFieldTypeAllowed() {
    DataHubPolicyInfo patched = createPolicyInfoWithFilter("FIELD_FROM_NEWER_BUILD", "x");
    patched.setDescription("updated");
    assertEquals(
        preCommitCount(
            appliedPatch(createPolicyInfoWithFilter("FIELD_FROM_NEWER_BUILD", "x"), patched)),
        0);
  }

  /** With unknown enums not tolerated, a stored unknown field type is rejected, as on UPSERT. */
  @Test
  public void testAppliedPatchKeepingStoredFieldTypeRejectedWhenStrict() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    DataHubPolicyInfo patched = createPolicyInfoWithFilter("FIELD_FROM_NEWER_BUILD", "x");
    patched.setDescription("updated");
    assertEquals(
        preCommitCount(
            appliedPatch(createPolicyInfoWithFilter("FIELD_FROM_NEWER_BUILD", "x"), patched)),
        1);
  }

  /** Non-patch writes are checked once, at the request stage. */
  @Test
  public void testPreCommitIgnoresNonPatchWrites() {
    TestMCP item =
        appliedPatch(
            createPolicyInfoWithFilter("TYPE", "dataset"),
            createPolicyInfoWithFilter("INVALID_FIELD_TYPE", "x"));
    assertEquals(preCommitCount(item.toBuilder().metadataChangeProposal(null).build()), 0);
  }

  @DataProvider
  public Object[][] validUrnValues() {
    return new Object[][] {
      {"URN", "urn:li:dataset:(urn:li:dataPlatform:hive,db.tbl,PROD)"},
      {"URN", "urn:li:tag:PII"},
      {"RESOURCE_URN", "urn:li:chart:(looker,1)"},
      {"DOMAIN", "urn:li:domain:engineering"},
      {"CONTAINER", "urn:li:container:abc"},
      {"TAG", "urn:li:tag:Business Critical"},
      {"GLOSSARY", "urn:li:glossaryTerm:pii"},
      {"GLOSSARY", "urn:li:glossaryNode:privacy"},
      {"OWNER", "urn:li:corpuser:jdoe"},
      {"OWNER", "urn:li:corpGroup:eng"},
      {"GROUP_MEMBERSHIP", "urn:li:corpGroup:eng"},
      {
        "DATA_PLATFORM_INSTANCE",
        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:hive,production)"
      },
      // Existing entities can have legacy characters in their URN.
      {"TAG", "urn:li:tag:a,b"},
      // Not a URN field.
      {"TYPE", "dataset"},
    };
  }

  @Test(dataProvider = "validUrnValues")
  public void testValidUrnValueAccepted(String field, String value) {
    assertEquals(proposedErrors(createPolicyInfoWithFilter(field, value)), List.of());
  }

  @DataProvider
  public Object[][] invalidUrnValues() {
    return new Object[][] {
      {"DOMAIN", "some_non_urn_string"},
      {"DOMAIN", ""},
      {"DOMAIN", "urn:li:tag:PII"},
      {"GROUP_MEMBERSHIP", "urn:li:corpuser:jdoe"},
      {"URN", "urn:li:notAnEntityType:x"},
      {"URN", "urn:li:dataset:foo"},
      {"RESOURCE_URN", "some_non_urn_string"},
    };
  }

  @Test(dataProvider = "invalidUrnValues")
  public void testInvalidUrnValueRejected(String field, String value) {
    List<String> errors = proposedErrors(createPolicyInfoWithFilter(field, value));
    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).contains("policy field " + field), errors.get(0));
    assertTrue(errors.get(0).contains("/resources/filter/criteria/*/values"), errors.get(0));
  }

  @Test
  public void testInvalidUrnValueInPrivilegeConstraintsRejected() {
    List<String> errors = proposedErrors(privilegeConstraints("DOMAIN", "some_non_urn_string"));
    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).contains("/resources/privilegeConstraints/criteria"), errors.get(0));
  }

  @Test
  public void testUrnValueCheckedByCondition() {
    assertEquals(proposedErrors(policy("TAG", "pii", PolicyMatchCondition.NOT_EQUALS)).size(), 1);
    assertEquals(
        proposedErrors(policy("TAG", "urn:li:tag:pii_", PolicyMatchCondition.STARTS_WITH)),
        List.of());
    assertEquals(
        proposedErrors(policy("URN", "urn:li:data", PolicyMatchCondition.STARTS_WITH)), List.of());
  }

  /** A policy saved before the check must stay editable, whatever the unknown-data handling. */
  @Test
  public void testStoredInvalidUrnValueAccepted() {
    storePolicy(createPolicyInfoWithFilter("DOMAIN", "bad"));
    DataHubPolicyInfo edited = createPolicyInfoWithFilter("DOMAIN", "bad").setState("INACTIVE");
    assertEquals(proposedErrors(edited), List.of());
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    assertEquals(proposedErrors(edited), List.of());

    criterion(edited).setValues(new StringArray("bad", "also_bad"));
    List<String> errors = proposedErrors(edited);
    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).contains("also_bad"), errors.get(0));
  }

  @Test
  public void testStoredInvalidUrnValueDoesNotAllowItElsewhere() {
    storePolicy(createPolicyInfoWithFilter("DOMAIN", "bad"));
    assertEquals(proposedErrors(createPolicyInfoWithFilter("TAG", "bad")).size(), 1);
    assertEquals(proposedErrors(privilegeConstraints("DOMAIN", "bad")).size(), 1);

    storePolicy(policy("TAG", "pii_", PolicyMatchCondition.STARTS_WITH));
    assertEquals(proposedErrors(createPolicyInfoWithFilter("TAG", "pii_")).size(), 1);
  }

  /** The policy editor rewrites both deprecated forms to a URN criterion on save. */
  @Test
  public void testStoredInvalidUrnValueAcceptedAfterEditorRewrite() {
    DataHubPolicyInfo rewritten = createPolicyInfoWithFilter("URN", "bad");

    storePolicy(createPolicyInfoWithFilter("RESOURCE_URN", "bad"));
    assertEquals(proposedErrors(rewritten), List.of());

    storePolicy(
        createBasicPolicyInfo()
            .setResources(new DataHubResourceFilter().setResources(new StringArray("bad"))));
    assertEquals(proposedErrors(rewritten), List.of());
    assertEquals(proposedErrors(privilegeConstraints("URN", "bad")).size(), 1);
  }

  @Test
  public void testValidPolicyDoesNotReadStoredPolicy() {
    proposedErrors(createPolicyInfoWithFilter("DOMAIN", "urn:li:domain:engineering"));
    verify(mockAspectRetriever, never()).getLatestSystemAspect(any(), any(Urn.class), any());
  }

  @Test
  public void testPatchFilterUrnValueValidated() {
    String ops =
        "[{\"op\":\"add\",\"path\":\"/resources/filter\",\"value\":"
            + "{\"criteria\":[{\"field\":\"DOMAIN\",\"values\":[\"bad\"],"
            + "\"condition\":\"EQUALS\"}]}}]";
    assertEquals(
        validator
            .validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_POLICY_URN, DATAHUB_POLICY_INFO_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        1);
  }

  /** Covers index-addressed ops and condition changes, which only show in the patched policy. */
  @Test
  public void testAppliedPatchUrnValues() {
    DataHubPolicyInfo valid = createPolicyInfoWithFilter("DOMAIN", "urn:li:domain:engineering");
    DataHubPolicyInfo invalid = createPolicyInfoWithFilter("DOMAIN", "bad");
    assertEquals(preCommitCount(appliedPatch(valid, invalid)), 1);
    assertEquals(
        preCommitCount(
            appliedPatch(policy("DOMAIN", "bad", PolicyMatchCondition.STARTS_WITH), invalid)),
        1);
    assertEquals(
        preCommitCount(
            appliedPatch(
                invalid, createPolicyInfoWithFilter("DOMAIN", "bad").setDescription("updated"))),
        0);
    assertEquals(
        preCommitCount(appliedPatch(valid, invalid).toBuilder().previousSystemAspect(null).build()),
        1);
  }

  @Test
  public void testCaseVariantStoredFieldStillChecksNewUrnValues() {
    DataHubPolicyInfo stored = createPolicyInfoWithFilter("domain", "marketing");
    storePolicy(stored);

    assertEquals(proposedErrors(stored), List.of());

    DataHubPolicyInfo edited = createPolicyInfoWithFilter("domain", "sales");
    List<String> errors = proposedErrors(edited);
    assertEquals(errors.size(), 1);
    assertTrue(errors.get(0).contains("sales"));
  }

  @Test
  public void testUrnValuesNotCheckedWhenDisabled() {
    validator.setValidateFilterUrns(false);
    DataHubPolicyInfo invalid = createPolicyInfoWithFilter("DOMAIN", "bad");
    assertEquals(proposedErrors(invalid), List.of());
    assertEquals(preCommitCount(appliedPatch(createBasicPolicyInfo(), invalid)), 0);
    assertEquals(proposedErrors(createPolicyInfoWithFilter("INVALID_FIELD", "x")).size(), 1);
  }

  private List<String> proposedErrors(DataHubPolicyInfo policyInfo) {
    return validator
        .validateProposed(
            OperationFingerprint.EMPTY,
            Set.of(
                TestMCP.builder()
                    .changeType(ChangeType.UPSERT)
                    .urn(TEST_POLICY_URN)
                    .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
                    .aspectSpec(
                        entityRegistry
                            .getEntitySpec(TEST_POLICY_URN.getEntityType())
                            .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
                    .recordTemplate(policyInfo)
                    .build()),
            mockRetrieverContext,
            null)
        .map(AspectValidationException::getMessage)
        .toList();
  }

  private void storePolicy(DataHubPolicyInfo policyInfo) {
    SystemAspect stored = mock(SystemAspect.class);
    when(stored.getRecordTemplate()).thenReturn(policyInfo);
    when(mockAspectRetriever.getLatestSystemAspect(
            any(), eq(TEST_POLICY_URN), eq(DATAHUB_POLICY_INFO_ASPECT_NAME)))
        .thenReturn(stored);
  }

  private DataHubPolicyInfo policy(String field, String value, PolicyMatchCondition condition) {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithFilter(field, value);
    criterion(policyInfo).setCondition(condition);
    return policyInfo;
  }

  private DataHubPolicyInfo privilegeConstraints(String field, String value) {
    DataHubPolicyInfo policyInfo = createPolicyInfoWithPrivilegeConstraints(field);
    policyInfo
        .getResources()
        .getPrivilegeConstraints()
        .getCriteria()
        .get(0)
        .setValues(new StringArray(value));
    return policyInfo;
  }

  private static PolicyMatchCriterion criterion(DataHubPolicyInfo policyInfo) {
    return policyInfo.getResources().getFilter().getCriteria().get(0);
  }

  private long preCommitCount(TestMCP item) {
    return validator
        .validatePreCommit(
            OperationFingerprint.EMPTY, List.<ChangeMCP>of(item), mockRetrieverContext)
        .count();
  }

  private TestMCP appliedPatch(DataHubPolicyInfo previous, DataHubPolicyInfo patched) {
    SystemAspect previousSystemAspect = mock(SystemAspect.class);
    when(previousSystemAspect.getRecordTemplate()).thenReturn(previous);
    return TestMCP.builder()
        .changeType(ChangeType.UPSERT)
        .urn(TEST_POLICY_URN)
        .entitySpec(entityRegistry.getEntitySpec(TEST_POLICY_URN.getEntityType()))
        .aspectSpec(
            entityRegistry
                .getEntitySpec(TEST_POLICY_URN.getEntityType())
                .getAspectSpec(DATAHUB_POLICY_INFO_ASPECT_NAME))
        .recordTemplate(patched)
        .previousSystemAspect(previousSystemAspect)
        .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.PATCH))
        .build();
  }

  private DataHubPolicyInfo createPolicyInfoWithFilter(String fieldType, String value) {
    DataHubPolicyInfo policyInfo = createBasicPolicyInfo();

    PolicyMatchCriterion criterion = new PolicyMatchCriterion();
    criterion.setField(fieldType);
    criterion.setValues(new StringArray(value));
    criterion.setCondition(PolicyMatchCondition.EQUALS);

    PolicyMatchFilter filter = new PolicyMatchFilter();
    filter.setCriteria(new PolicyMatchCriterionArray(criterion));

    DataHubResourceFilter resourceFilter = new DataHubResourceFilter();
    resourceFilter.setAllResources(false);
    resourceFilter.setFilter(filter);

    policyInfo.setResources(resourceFilter);
    return policyInfo;
  }

  private DataHubPolicyInfo createPolicyInfoWithPrivilegeConstraints(String fieldType) {
    DataHubPolicyInfo policyInfo = createBasicPolicyInfo();

    PolicyMatchCriterion criterion = new PolicyMatchCriterion();
    criterion.setField(fieldType);
    criterion.setValues(new StringArray("urn:li:domain:engineering"));
    criterion.setCondition(PolicyMatchCondition.EQUALS);

    PolicyMatchFilter filter = new PolicyMatchFilter();
    filter.setCriteria(new PolicyMatchCriterionArray(criterion));

    DataHubResourceFilter resourceFilter = new DataHubResourceFilter();
    resourceFilter.setAllResources(false);
    resourceFilter.setPrivilegeConstraints(filter);

    policyInfo.setResources(resourceFilter);
    return policyInfo;
  }

  private DataHubPolicyInfo createPolicyInfoWithMultipleFilters(
      String fieldType1, String fieldType2) {
    DataHubPolicyInfo policyInfo = createBasicPolicyInfo();

    PolicyMatchCriterion criterion1 = new PolicyMatchCriterion();
    criterion1.setField(fieldType1);
    criterion1.setValues(new StringArray("value1"));
    criterion1.setCondition(PolicyMatchCondition.EQUALS);

    PolicyMatchCriterion criterion2 = new PolicyMatchCriterion();
    criterion2.setField(fieldType2);
    criterion2.setValues(new StringArray("urn:li:domain:engineering"));
    criterion2.setCondition(PolicyMatchCondition.EQUALS);

    PolicyMatchFilter filter = new PolicyMatchFilter();
    filter.setCriteria(new PolicyMatchCriterionArray(criterion1, criterion2));

    DataHubResourceFilter resourceFilter = new DataHubResourceFilter();
    resourceFilter.setAllResources(false);
    resourceFilter.setFilter(filter);

    policyInfo.setResources(resourceFilter);
    return policyInfo;
  }
}
