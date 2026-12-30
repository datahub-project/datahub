package com.datahub.authorization;

import static com.linkedin.metadata.authorization.ApiGroup.ENTITY;
import static com.linkedin.metadata.authorization.ApiOperation.CREATE;
import static com.linkedin.metadata.authorization.ApiOperation.DELETE;
import static com.linkedin.metadata.authorization.ApiOperation.MANAGE;
import static com.linkedin.metadata.authorization.ApiOperation.READ;
import static com.linkedin.metadata.authorization.ApiOperation.UPDATE;
import static com.linkedin.metadata.authorization.PoliciesConfig.API_ENTITY_PRIVILEGE_MAP;
import static com.linkedin.metadata.authorization.PoliciesConfig.API_PRIVILEGE_MAP;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.authorization.ApiGroup;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.Conjunctive;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.util.Pair;
import io.datahubproject.test.metadata.context.TestAuthSession;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@SpringBootTest
@TestPropertySource(properties = {"authorization.restApiAuthorization=true"})
public class AuthUtilTest {

  // The AuthUtil @PostConstruct is not getting called from the unit tests, so calling
  // it explicitly.
  @BeforeClass
  public void beforeAll() {
    authUtil = new AuthUtil();
    authUtil.restApiAuthorizationEnabled = true;
    authUtil.init();
  }

  @Autowired private AuthUtil authUtil;

  private static final Authentication TEST_AUTH_A =
      new Authentication(new Actor(ActorType.USER, "testA"), "");
  private static final Authentication TEST_AUTH_B =
      new Authentication(new Actor(ActorType.USER, "testB"), "");
  private static final Urn TEST_ENTITY_1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:s3,1,PROD)");
  private static final Urn TEST_ENTITY_2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,2,PROD)");
  private static final Urn TEST_ENTITY_3 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,3,PROD)");
  private static final Urn TEST_GLOBAL_SETTINGS_URN = UrnUtils.getUrn("urn:li:globalSettings:0");
  private static final Urn TEST_SNAPSHOT_POLICY_URN =
      UrnUtils.getUrn("urn:li:versionSnapshotPolicy:dataset");
  private static final Urn TEST_DOCUMENT_URN = UrnUtils.getUrn("urn:li:document:new-document");
  private static final Urn TEST_INVITE_TOKEN_URN = UrnUtils.getUrn("urn:li:inviteToken:test-token");

  @Test
  public void testSimplePrivilegeGroupBuilder() {
    assertEquals(
        AuthUtil.buildDisjunctivePrivilegeGroup(
            AuthUtil.lookupAPIPrivilege(ENTITY, READ, "dataset")),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(List.of("VIEW_ENTITY_PAGE")),
                new ConjunctivePrivilegeGroup(List.of("GET_ENTITY_PRIVILEGE")),
                new ConjunctivePrivilegeGroup(List.of("EDIT_ENTITY")),
                new ConjunctivePrivilegeGroup(List.of("DELETE_ENTITY")))));
  }

  @Test
  public void testManageEntityPrivilegeGroupBuilder() {
    assertEquals(
        AuthUtil.buildDisjunctivePrivilegeGroup(
            AuthUtil.lookupEntityAPIPrivilege(MANAGE, Constants.POLICY_ENTITY_NAME)),
        new DisjunctivePrivilegeGroup(
            List.of(new ConjunctivePrivilegeGroup(List.of("MANAGE_POLICIES")))));
  }

  /**
   * Create, update and delete on a customFabricType are allowed by Manage Environments, or by the
   * matching entity privilege on that environment.
   */
  @Test
  public void testCustomFabricTypeApiPrivileges() {
    final Urn fabricTypeValue = UrnUtils.getUrn("urn:li:customFabricType:MY_ENV");
    final Urn otherValue = UrnUtils.getUrn("urn:li:customFabricType:OTHER_ENV");
    Authorizer authorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                Map.of("MANAGE_CUSTOM_FABRIC_TYPES", Set.of(fabricTypeValue, otherValue)),
                TEST_AUTH_B.getActor().toUrnStr(),
                Map.of(
                    "CREATE_ENTITY", Set.of(fabricTypeValue),
                    "EDIT_ENTITY", Set.of(fabricTypeValue),
                    "DELETE_ENTITY", Set.of(fabricTypeValue))));
    Authentication noGrants = new Authentication(new Actor(ActorType.USER, "testC"), "");

    for (com.linkedin.metadata.authorization.ApiOperation operation :
        List.of(CREATE, UPDATE, DELETE)) {
      assertTrue(
          AuthUtil.isAuthorizedEntityUrns(
              TestAuthSession.from(TEST_AUTH_A, authorizer),
              operation,
              List.of(fabricTypeValue, otherValue)),
          "MANAGE_CUSTOM_FABRIC_TYPES allows " + operation);
      assertTrue(
          AuthUtil.isAuthorizedEntityUrns(
              TestAuthSession.from(TEST_AUTH_B, authorizer), operation, List.of(fabricTypeValue)),
          "Entity privilege on the environment allows " + operation);
      assertFalse(
          AuthUtil.isAuthorizedEntityUrns(
              TestAuthSession.from(TEST_AUTH_B, authorizer), operation, List.of(otherValue)),
          "Entity privilege on one environment does not cover another for " + operation);
      assertFalse(
          AuthUtil.isAuthorizedEntityUrns(
              TestAuthSession.from(noGrants, authorizer), operation, List.of(fabricTypeValue)),
          "No privilege denies " + operation);
    }
  }

  /** Reading an environment accepts the same entity privileges as reading any other entity. */
  @Test
  public void testCustomFabricTypeReadMatchesGenericEntityRead() {
    final Urn fabricTypeValue = UrnUtils.getUrn("urn:li:customFabricType:MY_ENV");
    Authorizer authorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                Map.of("GET_ENTITY_PRIVILEGE", Set.of(fabricTypeValue))));
    Authentication noGrants = new Authentication(new Actor(ActorType.USER, "testC"), "");

    assertTrue(
        AuthUtil.isAuthorizedEntityUrns(
            TestAuthSession.from(TEST_AUTH_A, authorizer), READ, List.of(fabricTypeValue)));
    assertFalse(
        AuthUtil.isAuthorizedEntityUrns(
            TestAuthSession.from(noGrants, authorizer), READ, List.of(fabricTypeValue)));
  }

  @Test
  public void testIsAPIAuthorizedUrns() {
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                    Map.of(
                        "EDIT_ENTITY", Set.of(TEST_ENTITY_1, TEST_ENTITY_2),
                        "VIEW_ENTITY_PAGE", Set.of(TEST_ENTITY_3)),
                TEST_AUTH_B.getActor().toUrnStr(),
                    Map.of("VIEW_ENTITY_PAGE", Set.of(TEST_ENTITY_1, TEST_ENTITY_3))));

    // User A (Entity 1 & 2 Edit, View only Entity 3)
    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_ENTITY_3)),
        "Expected read allowed for all entities");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            ENTITY,
            List.of(
                Pair.of(ChangeType.UPSERT, TEST_ENTITY_1),
                Pair.of(ChangeType.UPSERT, TEST_ENTITY_2),
                Pair.of(ChangeType.UPSERT, TEST_ENTITY_3))),
        Map.of(
            Pair.of(ChangeType.UPSERT, TEST_ENTITY_1), 200,
            Pair.of(ChangeType.UPSERT, TEST_ENTITY_2), 200,
            Pair.of(ChangeType.UPSERT, TEST_ENTITY_3), 403),
        "Expected edit on entities 1 and 2 and denied on 3");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            ENTITY,
            List.of(
                Pair.of(ChangeType.DELETE, TEST_ENTITY_1),
                Pair.of(ChangeType.DELETE, TEST_ENTITY_2),
                Pair.of(ChangeType.DELETE, TEST_ENTITY_3))),
        Map.of(
            Pair.of(ChangeType.DELETE, TEST_ENTITY_1), 403,
            Pair.of(ChangeType.DELETE, TEST_ENTITY_2), 403,
            Pair.of(ChangeType.DELETE, TEST_ENTITY_3), 403),
        "Expected deny on delete for all entities");

    // User B Entity 2 Denied, Read access 1 & 3
    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_ENTITY_3)),
        "Expected read denied for based on entity 2");
    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_3)),
        "Expected read allowed due to exclusion of entity 2");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            ENTITY,
            List.of(
                Pair.of(ChangeType.UPSERT, TEST_ENTITY_1),
                Pair.of(ChangeType.UPSERT, TEST_ENTITY_2),
                Pair.of(ChangeType.UPSERT, TEST_ENTITY_3))),
        Map.of(
            Pair.of(ChangeType.UPSERT, TEST_ENTITY_1), 403,
            Pair.of(ChangeType.UPSERT, TEST_ENTITY_2), 403,
            Pair.of(ChangeType.UPSERT, TEST_ENTITY_3), 403),
        "Expected edit on entities 1-3 to be denied");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            ENTITY,
            List.of(
                Pair.of(ChangeType.DELETE, TEST_ENTITY_1),
                Pair.of(ChangeType.DELETE, TEST_ENTITY_2),
                Pair.of(ChangeType.DELETE, TEST_ENTITY_3))),
        Map.of(
            Pair.of(ChangeType.DELETE, TEST_ENTITY_1), 403,
            Pair.of(ChangeType.DELETE, TEST_ENTITY_2), 403,
            Pair.of(ChangeType.DELETE, TEST_ENTITY_3), 403),
        "Expected deny on delete for all entities");
  }

  @Test
  public void testReadInheritance() {
    assertTrue(
        AuthUtil.lookupAPIPrivilege(ApiGroup.ENTITY, ApiOperation.READ, "dataset")
            .containsAll(API_PRIVILEGE_MAP.get(ENTITY).get(READ)),
        "Expected most privileges to imply VIEW");
  }

  @Test
  public void testManageConjoin() {
    assertTrue(
        AuthUtil.lookupAPIPrivilege(ApiGroup.ENTITY, ApiOperation.MANAGE, "dataset")
            .contains(
                Conjunctive.of(
                    API_PRIVILEGE_MAP.get(ENTITY).get(UPDATE).get(0).get(0),
                    API_PRIVILEGE_MAP.get(ENTITY).get(ApiOperation.DELETE).get(0).get(0))),
        "Expected MANAGE to require both EDIT and DELETE");
  }

  @Test
  public void testEntityType() {
    assertTrue(
        AuthUtil.lookupEntityAPIPrivilege(ApiOperation.MANAGE, "dataset")
            .contains(
                Conjunctive.of(
                    API_PRIVILEGE_MAP.get(ENTITY).get(UPDATE).get(0).get(0),
                    API_PRIVILEGE_MAP.get(ENTITY).get(ApiOperation.DELETE).get(0).get(0))),
        "Expected MANAGE on dataset to require both EDIT and DELETE");

    assertTrue(
        AuthUtil.lookupEntityAPIPrivilege(ApiOperation.MANAGE, "dataHubPolicy")
            .contains(
                Conjunctive.of(
                    API_ENTITY_PRIVILEGE_MAP.get("dataHubPolicy").get(UPDATE).get(0).get(0))),
        "Expected MANAGE permission directly on dataHubPolicy entity");

    assertEquals(
        AuthUtil.buildDisjunctivePrivilegeGroup(
            AuthUtil.lookupEntityAPIPrivilege(UPDATE, "globalSettings")),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(
                    List.of(PoliciesConfig.MANAGE_GLOBAL_SETTINGS.getType())))),
        "Expected UPDATE on globalSettings to require MANAGE_GLOBAL_SETTINGS");

    assertTrue(
        AuthUtil.lookupEntityAPIPrivilege(READ, "globalSettings")
            .contains(Conjunctive.of(PoliciesConfig.MANAGE_GLOBAL_SETTINGS)),
        "Expected READ on globalSettings to allow MANAGE_GLOBAL_SETTINGS as an alternative");
    assertTrue(
        AuthUtil.lookupEntityAPIPrivilege(ApiOperation.EXISTS, "globalSettings")
            .contains(Conjunctive.of(PoliciesConfig.MANAGE_GLOBAL_SETTINGS)),
        "Expected EXISTS on globalSettings to allow MANAGE_GLOBAL_SETTINGS as an alternative");

    assertEquals(
        AuthUtil.buildDisjunctivePrivilegeGroup(
            AuthUtil.lookupEntityAPIPrivilege(CREATE, "globalSettings")),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(
                    List.of(PoliciesConfig.MANAGE_GLOBAL_SETTINGS.getType())))),
        "Expected CREATE on globalSettings to require MANAGE_GLOBAL_SETTINGS");

    assertEquals(
        AuthUtil.buildDisjunctivePrivilegeGroup(
            AuthUtil.lookupEntityAPIPrivilege(DELETE, "globalSettings")),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(
                    List.of(PoliciesConfig.MANAGE_GLOBAL_SETTINGS.getType())))),
        "Expected DELETE on globalSettings to require MANAGE_GLOBAL_SETTINGS");

    assertEquals(
        AuthUtil.buildDisjunctivePrivilegeGroup(
            AuthUtil.lookupEntityAPIPrivilege(MANAGE, "globalSettings")),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(
                    List.of(PoliciesConfig.MANAGE_GLOBAL_SETTINGS.getType())))),
        "Expected MANAGE on globalSettings to require MANAGE_GLOBAL_SETTINGS for update and delete");

    assertTrue(
        AuthUtil.lookupEntityAPIPrivilege(READ, "globalSettings")
            .contains(Conjunctive.of(PoliciesConfig.VIEW_ENTITY_PAGE_PRIVILEGE)),
        "Expected READ on globalSettings to retain standard entity read privileges");
    assertTrue(
        AuthUtil.lookupEntityAPIPrivilege(ApiOperation.EXISTS, "globalSettings")
            .contains(
                Conjunctive.of(
                    API_PRIVILEGE_MAP.get(ENTITY).get(ApiOperation.EXISTS).get(0).get(0))),
        "Expected EXISTS on globalSettings to retain standard entity exists privileges");
  }

  @Test
  public void testGlobalSettingsRestApiAuthorization() {
    final String actorEditOnly = "urn:li:corpuser:globalSettingsEdit";
    final String actorManage = "urn:li:corpuser:globalSettingsManage";
    final String actorView = "urn:li:corpuser:globalSettingsView";

    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                actorEditOnly, Map.of("EDIT_ENTITY", Set.of(TEST_GLOBAL_SETTINGS_URN)),
                actorManage,
                    Map.of(
                        PoliciesConfig.MANAGE_GLOBAL_SETTINGS.getType(),
                        Set.of(TEST_GLOBAL_SETTINGS_URN)),
                actorView, Map.of("VIEW_ENTITY_PAGE", Set.of(TEST_GLOBAL_SETTINGS_URN))));

    Authentication authEditOnly =
        new Authentication(new Actor(ActorType.USER, "globalSettingsEdit"), "");
    Authentication authManage =
        new Authentication(new Actor(ActorType.USER, "globalSettingsManage"), "");
    Authentication authView =
        new Authentication(new Actor(ActorType.USER, "globalSettingsView"), "");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authEditOnly, mockAuthorizer),
            ENTITY,
            List.of(Pair.of(ChangeType.UPSERT, TEST_GLOBAL_SETTINGS_URN))),
        Map.of(Pair.of(ChangeType.UPSERT, TEST_GLOBAL_SETTINGS_URN), 403),
        "EDIT_ENTITY alone must not authorize globalSettings mutation");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authEditOnly, mockAuthorizer),
            ENTITY,
            List.of(Pair.of(ChangeType.CREATE_ENTITY, TEST_GLOBAL_SETTINGS_URN))),
        Map.of(Pair.of(ChangeType.CREATE_ENTITY, TEST_GLOBAL_SETTINGS_URN), 403),
        "EDIT_ENTITY alone must not authorize globalSettings create");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authManage, mockAuthorizer),
            ENTITY,
            List.of(
                Pair.of(ChangeType.UPSERT, TEST_GLOBAL_SETTINGS_URN),
                Pair.of(ChangeType.DELETE, TEST_GLOBAL_SETTINGS_URN),
                Pair.of(ChangeType.CREATE_ENTITY, TEST_GLOBAL_SETTINGS_URN))),
        Map.of(
            Pair.of(ChangeType.UPSERT, TEST_GLOBAL_SETTINGS_URN), 200,
            Pair.of(ChangeType.DELETE, TEST_GLOBAL_SETTINGS_URN), 200,
            Pair.of(ChangeType.CREATE_ENTITY, TEST_GLOBAL_SETTINGS_URN), 200),
        "MANAGE_GLOBAL_SETTINGS should authorize globalSettings mutations");

    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authView, mockAuthorizer),
            READ,
            List.of(TEST_GLOBAL_SETTINGS_URN)),
        "VIEW_ENTITY_PAGE should authorize globalSettings read");

    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authManage, mockAuthorizer),
            READ,
            List.of(TEST_GLOBAL_SETTINGS_URN)),
        "MANAGE_GLOBAL_SETTINGS should authorize globalSettings read as an alternative");
  }

  @DataProvider(name = "systemEntityPrivileges")
  public Object[][] systemEntityPrivileges() {
    return new Object[][] {
      {
        UrnUtils.getUrn("urn:li:dataHubConnection:test-connection"),
        PoliciesConfig.MANAGE_CONNECTIONS_PRIVILEGE
      },
      {
        UrnUtils.getUrn("urn:li:dataHubRetention:test-retention"),
        PoliciesConfig.MANAGE_SYSTEM_OPERATIONS_PRIVILEGE
      },
      {
        UrnUtils.getUrn("urn:li:dataHubUpgrade:test-upgrade"),
        PoliciesConfig.MANAGE_SYSTEM_OPERATIONS_PRIVILEGE
      },
    };
  }

  @Test(dataProvider = "systemEntityPrivileges")
  public void testSystemEntityRestApiAuthorization(
      Urn entityUrn, PoliciesConfig.Privilege requiredPrivilege) {
    final String entityType = entityUrn.getEntityType();
    final String actorView = "urn:li:corpuser:" + entityType + "View";
    final String actorEdit = "urn:li:corpuser:" + entityType + "Edit";
    final String actorManage = "urn:li:corpuser:" + entityType + "Manage";

    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                actorView,
                Map.of(
                    "VIEW_ENTITY_PAGE", Set.of(entityUrn),
                    "GET_ENTITY_PRIVILEGE", Set.of(entityUrn)),
                actorEdit,
                Map.of(
                    "EDIT_ENTITY", Set.of(entityUrn),
                    "CREATE_ENTITY", Set.of(entityUrn),
                    "DELETE_ENTITY", Set.of(entityUrn)),
                actorManage,
                Map.of(requiredPrivilege.getType(), Set.of(entityUrn))));

    Authentication authView =
        new Authentication(new Actor(ActorType.USER, entityType + "View"), "");
    Authentication authEdit =
        new Authentication(new Actor(ActorType.USER, entityType + "Edit"), "");
    Authentication authManage =
        new Authentication(new Actor(ActorType.USER, entityType + "Manage"), "");

    final List<Pair<ChangeType, Urn>> mutations =
        List.of(
            Pair.of(ChangeType.UPSERT, entityUrn),
            Pair.of(ChangeType.CREATE_ENTITY, entityUrn),
            Pair.of(ChangeType.DELETE, entityUrn));

    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authView, mockAuthorizer), READ, List.of(entityUrn)),
        "Standard entity read privileges must not authorize " + entityType + " read");
    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authEdit, mockAuthorizer), READ, List.of(entityUrn)),
        "EDIT_ENTITY must not authorize " + entityType + " read");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authEdit, mockAuthorizer), ENTITY, mutations),
        Map.of(
            Pair.of(ChangeType.UPSERT, entityUrn), 403,
            Pair.of(ChangeType.CREATE_ENTITY, entityUrn), 403,
            Pair.of(ChangeType.DELETE, entityUrn), 403),
        "Standard entity write privileges must not authorize " + entityType + " mutation");

    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authManage, mockAuthorizer), READ, List.of(entityUrn)),
        requiredPrivilege.getType() + " should authorize " + entityType + " read");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authManage, mockAuthorizer), ENTITY, mutations),
        Map.of(
            Pair.of(ChangeType.UPSERT, entityUrn), 200,
            Pair.of(ChangeType.CREATE_ENTITY, entityUrn), 200,
            Pair.of(ChangeType.DELETE, entityUrn), 200),
        requiredPrivilege.getType() + " should authorize " + entityType + " mutations");
  }

  @Test
  public void testExecutionRequestReadNeedsManageIngestion() {
    final Urn urn = UrnUtils.getUrn("urn:li:dataHubExecutionRequest:test-run");
    final Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                "urn:li:corpuser:viewer",
                Map.of(
                    "VIEW_ENTITY_PAGE", Set.of(urn),
                    "GET_ENTITY_PRIVILEGE", Set.of(urn)),
                "urn:li:corpuser:editor",
                Map.of(
                    "EDIT_ENTITY", Set.of(urn),
                    "CREATE_ENTITY", Set.of(urn),
                    "DELETE_ENTITY", Set.of(urn)),
                "urn:li:corpuser:ingestionManager",
                Map.of("MANAGE_INGESTION", Set.of(urn))));
    final AuthorizationSession viewer =
        TestAuthSession.from(
            new Authentication(new Actor(ActorType.USER, "viewer"), ""), mockAuthorizer);
    final AuthorizationSession editor =
        TestAuthSession.from(
            new Authentication(new Actor(ActorType.USER, "editor"), ""), mockAuthorizer);
    final AuthorizationSession ingestionManager =
        TestAuthSession.from(
            new Authentication(new Actor(ActorType.USER, "ingestionManager"), ""), mockAuthorizer);

    assertFalse(AuthUtil.isAPIAuthorizedEntityUrns(viewer, READ, List.of(urn)));
    assertFalse(AuthUtil.isAPIAuthorizedEntityUrns(editor, READ, List.of(urn)));
    assertTrue(AuthUtil.isAPIAuthorizedEntityUrns(ingestionManager, READ, List.of(urn)));

    // Ingestion tokens record their runs with the default write privileges.
    final List<Pair<ChangeType, Urn>> writes =
        List.of(Pair.of(ChangeType.UPSERT, urn), Pair.of(ChangeType.CREATE_ENTITY, urn));
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(editor, ENTITY, writes),
        Map.of(writes.get(0), 200, writes.get(1), 200));
  }

  @Test
  public void testVersionSnapshotPolicyRestApiAuthorization() {
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                "urn:li:corpuser:policyEdit",
                Map.of("EDIT_ENTITY", Set.of(TEST_SNAPSHOT_POLICY_URN)),
                "urn:li:corpuser:policyManage",
                Map.of(
                    PoliciesConfig.MANAGE_GLOBAL_SETTINGS.getType(),
                    Set.of(TEST_SNAPSHOT_POLICY_URN))));
    Authentication authEditOnly = new Authentication(new Actor(ActorType.USER, "policyEdit"), "");
    Authentication authManage = new Authentication(new Actor(ActorType.USER, "policyManage"), "");
    List<Pair<ChangeType, Urn>> writes =
        List.of(
            Pair.of(ChangeType.UPSERT, TEST_SNAPSHOT_POLICY_URN),
            Pair.of(ChangeType.CREATE_ENTITY, TEST_SNAPSHOT_POLICY_URN),
            Pair.of(ChangeType.DELETE, TEST_SNAPSHOT_POLICY_URN));

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authEditOnly, mockAuthorizer), ENTITY, writes),
        Map.of(writes.get(0), 403, writes.get(1), 403, writes.get(2), 403),
        "EDIT_ENTITY alone must not change a version snapshot policy");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authManage, mockAuthorizer), ENTITY, writes),
        Map.of(writes.get(0), 200, writes.get(1), 200, writes.get(2), 200),
        "MANAGE_GLOBAL_SETTINGS changes version snapshot policies");
  }

  @Test
  public void testInviteTokenRestApiAuthorization() {
    final String actorEditOnly = "urn:li:corpuser:inviteTokenEdit";
    final String actorManage = "urn:li:corpuser:inviteTokenManage";
    final String actorView = "urn:li:corpuser:inviteTokenView";

    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                actorEditOnly,
                Map.of(
                    "EDIT_ENTITY", Set.of(TEST_INVITE_TOKEN_URN),
                    "CREATE_ENTITY", Set.of(TEST_INVITE_TOKEN_URN)),
                actorManage,
                Map.of(
                    PoliciesConfig.MANAGE_USER_CREDENTIALS_PRIVILEGE.getType(),
                    Set.of(TEST_INVITE_TOKEN_URN)),
                actorView,
                Map.of(
                    "VIEW_ENTITY_PAGE", Set.of(TEST_INVITE_TOKEN_URN),
                    "GET_ENTITY_PRIVILEGE", Set.of(TEST_INVITE_TOKEN_URN))));

    Authentication authEditOnly =
        new Authentication(new Actor(ActorType.USER, "inviteTokenEdit"), "");
    Authentication authManage =
        new Authentication(new Actor(ActorType.USER, "inviteTokenManage"), "");
    Authentication authView = new Authentication(new Actor(ActorType.USER, "inviteTokenView"), "");

    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authView, mockAuthorizer), READ, List.of(TEST_INVITE_TOKEN_URN)),
        "Standard entity read privileges must not authorize inviteToken read");

    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authEditOnly, mockAuthorizer),
            READ,
            List.of(TEST_INVITE_TOKEN_URN)),
        "EDIT_ENTITY must not authorize inviteToken read");

    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrns(
            TestAuthSession.from(authManage, mockAuthorizer), READ, List.of(TEST_INVITE_TOKEN_URN)),
        "MANAGE_USER_CREDENTIALS should authorize inviteToken read");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authEditOnly, mockAuthorizer),
            ENTITY,
            List.of(
                Pair.of(ChangeType.UPSERT, TEST_INVITE_TOKEN_URN),
                Pair.of(ChangeType.CREATE_ENTITY, TEST_INVITE_TOKEN_URN))),
        Map.of(
            Pair.of(ChangeType.UPSERT, TEST_INVITE_TOKEN_URN), 403,
            Pair.of(ChangeType.CREATE_ENTITY, TEST_INVITE_TOKEN_URN), 403),
        "EDIT_ENTITY and CREATE_ENTITY must not authorize inviteToken mutation");

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(authManage, mockAuthorizer),
            ENTITY,
            List.of(
                Pair.of(ChangeType.UPSERT, TEST_INVITE_TOKEN_URN),
                Pair.of(ChangeType.DELETE, TEST_INVITE_TOKEN_URN),
                Pair.of(ChangeType.CREATE_ENTITY, TEST_INVITE_TOKEN_URN))),
        Map.of(
            Pair.of(ChangeType.UPSERT, TEST_INVITE_TOKEN_URN), 200,
            Pair.of(ChangeType.DELETE, TEST_INVITE_TOKEN_URN), 200,
            Pair.of(ChangeType.CREATE_ENTITY, TEST_INVITE_TOKEN_URN), 200),
        "MANAGE_USER_CREDENTIALS should authorize inviteToken mutations");
  }

  @Test
  public void testDocumentCreateAllowsEntityCreateEditOrManageDocuments() {
    Authentication createOnly =
        new Authentication(new Actor(ActorType.USER, "documentCreateOnly"), "");
    Authentication editOnly = new Authentication(new Actor(ActorType.USER, "documentEditOnly"), "");
    Authentication manageDocuments =
        new Authentication(new Actor(ActorType.USER, "documentManager"), "");
    Authentication viewOnly = new Authentication(new Actor(ActorType.USER, "documentViewOnly"), "");
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                createOnly.getActor().toUrnStr(),
                    Map.of("CREATE_ENTITY", Set.of(TEST_DOCUMENT_URN)),
                editOnly.getActor().toUrnStr(), Map.of("EDIT_ENTITY", Set.of(TEST_DOCUMENT_URN)),
                manageDocuments.getActor().toUrnStr(),
                    Map.of(
                        PoliciesConfig.MANAGE_DOCUMENTS_PRIVILEGE.getType(),
                        Set.of(TEST_DOCUMENT_URN)),
                viewOnly.getActor().toUrnStr(),
                    Map.of("VIEW_ENTITY_PAGE", Set.of(TEST_DOCUMENT_URN))));
    Pair<ChangeType, Urn> create = Pair.of(ChangeType.CREATE_ENTITY, TEST_DOCUMENT_URN);

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer), ENTITY, List.of(create)),
        Map.of(create, 200));
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(editOnly, mockAuthorizer), ENTITY, List.of(create)),
        Map.of(create, 200));
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(manageDocuments, mockAuthorizer), ENTITY, List.of(create)),
        Map.of(create, 200));
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(viewOnly, mockAuthorizer), ENTITY, List.of(create)),
        Map.of(create, 403));
  }

  @Test
  public void testExistenceAwareCreateEntityRequiresEditWhenEntityExists() {
    Authentication createOnly =
        new Authentication(new Actor(ActorType.USER, "createOnlyNoEdit"), "");
    Authentication editOnly = new Authentication(new Actor(ActorType.USER, "editOnlyNoCreate"), "");
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                createOnly.getActor().toUrnStr(), Map.of("CREATE_ENTITY", Set.of(TEST_ENTITY_1)),
                editOnly.getActor().toUrnStr(), Map.of("EDIT_ENTITY", Set.of(TEST_ENTITY_1))));
    Pair<ChangeType, Urn> createEntity = Pair.of(ChangeType.CREATE_ENTITY, TEST_ENTITY_1);
    Pair<ChangeType, Urn> upsert = Pair.of(ChangeType.UPSERT, TEST_ENTITY_1);
    Map<Urn, Boolean> exists = Map.of(TEST_ENTITY_1, true);
    Map<Urn, Boolean> missing = Map.of(TEST_ENTITY_1, false);

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer),
            ENTITY,
            List.of(createEntity),
            exists),
        Map.of(createEntity, 403),
        "CREATE_ENTITY-only must not overwrite an existing entity");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(editOnly, mockAuthorizer), ENTITY, List.of(createEntity), exists),
        Map.of(createEntity, 200),
        "EDIT_ENTITY authorizes CREATE_ENTITY change type when entity already exists");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer),
            ENTITY,
            List.of(createEntity),
            missing),
        Map.of(createEntity, 200),
        "CREATE_ENTITY-only may create a missing entity");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer), ENTITY, List.of(upsert), missing),
        Map.of(upsert, 200),
        "UPSERT on missing entity uses CREATE privilege path");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer), ENTITY, List.of(upsert), exists),
        Map.of(upsert, 403),
        "UPSERT on existing entity requires EDIT, not CREATE_ENTITY alone");
  }

  @Test
  public void testPatchOnMissingEntityIsCreate() {
    Authentication createOnly =
        new Authentication(new Actor(ActorType.USER, "createOnlyPatch"), "");
    Authentication editOnly = new Authentication(new Actor(ActorType.USER, "editOnlyPatch"), "");
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                createOnly.getActor().toUrnStr(), Map.of("CREATE_ENTITY", Set.of(TEST_ENTITY_1)),
                editOnly.getActor().toUrnStr(), Map.of("EDIT_ENTITY", Set.of(TEST_ENTITY_1))));
    Pair<ChangeType, Urn> patch = Pair.of(ChangeType.PATCH, TEST_ENTITY_1);
    Map<Urn, Boolean> missing = Map.of(TEST_ENTITY_1, false);
    Map<Urn, Boolean> exists = Map.of(TEST_ENTITY_1, true);

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer), ENTITY, List.of(patch), missing),
        Map.of(patch, 200),
        "PATCH on a missing entity creates it, like UPSERT");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer), ENTITY, List.of(patch), exists),
        Map.of(patch, 403),
        "PATCH on an existing entity requires EDIT_ENTITY, not CREATE_ENTITY alone");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer), ENTITY, List.of(patch), null),
        Map.of(patch, 403),
        "Without existence information PATCH requires EDIT_ENTITY");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(editOnly, mockAuthorizer), ENTITY, List.of(patch), missing),
        Map.of(patch, 200),
        "EDIT_ENTITY is inside the create privilege group");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(editOnly, mockAuthorizer), ENTITY, List.of(patch), exists),
        Map.of(patch, 200),
        "PATCH on an existing entity requires EDIT_ENTITY");
  }

  /**
   * Where an entity type's create privileges do not include its edit privileges, a PATCH that
   * creates the entity needs the create privilege, as an UPSERT does. An existing entity still
   * accepts the edit privilege.
   */
  @Test
  public void testPatchOnMissingEntityUsesTheTypeCreatePrivileges() {
    Authentication editOnly =
        new Authentication(new Actor(ActorType.USER, "editOnlyTypedPatch"), "");
    Authentication userEditor =
        new Authentication(new Actor(ActorType.USER, "userEditorPatch"), "");
    Urn ingestionSource = UrnUtils.getUrn("urn:li:dataHubIngestionSource:patched");
    Urn structuredProperty = UrnUtils.getUrn("urn:li:structuredProperty:patched");
    Urn user = UrnUtils.getUrn("urn:li:corpuser:patched");
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                editOnly.getActor().toUrnStr(),
                Map.of("EDIT_ENTITY", Set.of(ingestionSource, structuredProperty)),
                userEditor.getActor().toUrnStr(),
                Map.of("UPDATE_USERS_AND_GROUPS", Set.of(user))));

    for (Urn urn : List.of(ingestionSource, structuredProperty)) {
      Pair<ChangeType, Urn> patch = Pair.of(ChangeType.PATCH, urn);
      assertEquals(
          AuthUtil.isAPIAuthorizedUrns(
              TestAuthSession.from(editOnly, mockAuthorizer),
              ENTITY,
              List.of(patch),
              Map.of(urn, false)),
          Map.of(patch, 403),
          "Edit Entity does not create " + urn.getEntityType());
      assertEquals(
          AuthUtil.isAPIAuthorizedUrns(
              TestAuthSession.from(editOnly, mockAuthorizer),
              ENTITY,
              List.of(patch),
              Map.of(urn, true)),
          Map.of(patch, 200),
          "Edit Entity still edits an existing " + urn.getEntityType());
    }

    Pair<ChangeType, Urn> userPatch = Pair.of(ChangeType.PATCH, user);
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(userEditor, mockAuthorizer),
            ENTITY,
            List.of(userPatch),
            Map.of(user, false)),
        Map.of(userPatch, 403),
        "Update Users & Groups does not create a user");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(userEditor, mockAuthorizer),
            ENTITY,
            List.of(userPatch),
            Map.of(user, true)),
        Map.of(userPatch, 200),
        "Update Users & Groups still edits an existing user");
  }

  /** A schema field that is not stored as an entity is still a column of an existing dataset. */
  @Test
  public void testPatchOnSchemaFieldIsAlwaysAnEdit() {
    Authentication createOnly =
        new Authentication(new Actor(ActorType.USER, "createOnlyFieldPatch"), "");
    Urn field =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD),col_a)");
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(createOnly.getActor().toUrnStr(), Map.of("CREATE_ENTITY", Set.of(field))));
    Pair<ChangeType, Urn> patch = Pair.of(ChangeType.PATCH, field);

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer),
            ENTITY,
            List.of(patch),
            Map.of(field, false)),
        Map.of(patch, 403));
  }

  @Test
  public void testExistenceAwareMissingMapKeyFallsBackToHistoricalMapping() {
    Authentication createOnly =
        new Authentication(new Actor(ActorType.USER, "createOnlyMissingKey"), "");
    Authentication editOnly =
        new Authentication(new Actor(ActorType.USER, "editOnlyMissingKey"), "");
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                createOnly.getActor().toUrnStr(), Map.of("CREATE_ENTITY", Set.of(TEST_ENTITY_1)),
                editOnly.getActor().toUrnStr(), Map.of("EDIT_ENTITY", Set.of(TEST_ENTITY_1))));
    Pair<ChangeType, Urn> upsert = Pair.of(ChangeType.UPSERT, TEST_ENTITY_1);
    // Non-null map without this URN must not be treated as "does not exist".
    Map<Urn, Boolean> incomplete = Map.of(TEST_ENTITY_2, false);

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer), ENTITY, List.of(upsert), incomplete),
        Map.of(upsert, 403),
        "missing entityExists key keeps historical UPSERT→UPDATE mapping");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(editOnly, mockAuthorizer), ENTITY, List.of(upsert), incomplete),
        Map.of(upsert, 200),
        "EDIT_ENTITY still authorizes UPSERT when existence for URN is unknown");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer),
            ENTITY,
            List.of(upsert),
            Map.of(TEST_ENTITY_1, false)),
        Map.of(upsert, 200),
        "explicit false still remaps UPSERT to CREATE");
  }

  @Test
  public void testChangeTypeCreateAlwaysRequiresEditEntity() {
    Authentication createOnly =
        new Authentication(new Actor(ActorType.USER, "createOnlyAspectCreate"), "");
    Authentication editOnly =
        new Authentication(new Actor(ActorType.USER, "editOnlyAspectCreate"), "");
    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                createOnly.getActor().toUrnStr(), Map.of("CREATE_ENTITY", Set.of(TEST_ENTITY_1)),
                editOnly.getActor().toUrnStr(), Map.of("EDIT_ENTITY", Set.of(TEST_ENTITY_1))));
    Pair<ChangeType, Urn> aspectCreate = Pair.of(ChangeType.CREATE, TEST_ENTITY_1);
    Map<Urn, Boolean> missing = Map.of(TEST_ENTITY_1, false);

    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(createOnly, mockAuthorizer),
            ENTITY,
            List.of(aspectCreate),
            missing),
        Map.of(aspectCreate, 403),
        "ChangeType.CREATE (aspect create-if-not-exists) requires EDIT_ENTITY");
    assertEquals(
        AuthUtil.isAPIAuthorizedUrns(
            TestAuthSession.from(editOnly, mockAuthorizer), ENTITY, List.of(aspectCreate), missing),
        Map.of(aspectCreate, 200),
        "EDIT_ENTITY authorizes ChangeType.CREATE for createAspect defaults");
  }

  @Test
  public void testIsAPIAuthorizedEntityUrnsWithSubResources() {
    // Create some tag entities for subresources
    final Urn TEST_SUB_ENTITY_1 = UrnUtils.getUrn("urn:li:tag:tag1");
    final Urn TEST_SUB_ENTITY_2 = UrnUtils.getUrn("urn:li:tag:tag2");
    final Urn TEST_SUB_ENTITY_3 = UrnUtils.getUrn("urn:li:tag:tag3");

    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                Map.of(
                    "EDIT_ENTITY",
                        Set.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_SUB_ENTITY_1, TEST_SUB_ENTITY_2),
                    "VIEW_ENTITY_PAGE", Set.of(TEST_ENTITY_3, TEST_SUB_ENTITY_3),
                    "VIEW_ENTITY",
                        Set.of(
                            TEST_ENTITY_1,
                            TEST_ENTITY_2,
                            TEST_ENTITY_3,
                            TEST_SUB_ENTITY_1,
                            TEST_SUB_ENTITY_2,
                            TEST_SUB_ENTITY_3)),
                TEST_AUTH_B.getActor().toUrnStr(),
                Map.of(
                    "VIEW_ENTITY_PAGE", Set.of(TEST_ENTITY_1, TEST_ENTITY_3, TEST_SUB_ENTITY_1),
                    "VIEW_ENTITY", Set.of(TEST_ENTITY_1, TEST_ENTITY_3, TEST_SUB_ENTITY_1))));

    // Test User A - should have read access to all main entities and subresources
    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_ENTITY_3),
            List.of(TEST_SUB_ENTITY_1, TEST_SUB_ENTITY_2, TEST_SUB_ENTITY_3)),
        "Expected User A to have read access to all entities and subresources");

    // Test User A - should have update access to entities 1 & 2 and subresources 1 & 2, but not
    // entity 3 or subresource 3
    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            UPDATE,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_ENTITY_3),
            List.of(TEST_SUB_ENTITY_1, TEST_SUB_ENTITY_2, TEST_SUB_ENTITY_3)),
        "Expected User A to be denied update access due to entity 3 and subresource 3 restrictions");

    // Test User A - should have update access when excluding restricted entities/subresources
    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            UPDATE,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2),
            List.of(TEST_SUB_ENTITY_1, TEST_SUB_ENTITY_2)),
        "Expected User A to have update access to entities 1 & 2 and subresources 1 & 2");

    // Test User B - should have limited read access
    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_ENTITY_3),
            List.of(TEST_SUB_ENTITY_1, TEST_SUB_ENTITY_2, TEST_SUB_ENTITY_3)),
        "Expected User B to be denied read access due to entity 2 and subresource 2 & 3 restrictions");

    // Test User B - should have read access to allowed entities and subresources only
    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_3),
            List.of(TEST_SUB_ENTITY_1)),
        "Expected User B to have read access to allowed entities and subresources");

    // Test User B - should be denied update access to all entities and subresources
    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            UPDATE,
            List.of(TEST_ENTITY_1),
            List.of(TEST_SUB_ENTITY_1)),
        "Expected User B to be denied update access to all entities and subresources");

    // Test with empty subresources - should work like the regular method
    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_ENTITY_3),
            List.of()),
        "Expected method to work with empty subresources list for User A");

    assertFalse(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            READ,
            List.of(TEST_ENTITY_1, TEST_ENTITY_2, TEST_ENTITY_3),
            List.of()),
        "Expected method to work with empty subresources list for User B (denied due to entity 2)");

    // Test with empty main resources but with subresources
    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            READ,
            List.of(),
            List.of(TEST_SUB_ENTITY_1, TEST_SUB_ENTITY_2, TEST_SUB_ENTITY_3)),
        "Expected User A to have read access to subresources only");

    assertTrue(
        AuthUtil.isAPIAuthorizedEntityUrnsWithSubResources(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            READ,
            List.of(),
            List.of(TEST_SUB_ENTITY_1, TEST_SUB_ENTITY_2, TEST_SUB_ENTITY_3)),
        "Expected User B to be allowed access to subresources 2 & 3");
  }

  @Test
  public void testIsAPIAuthorizedForTagModification() {
    final Urn TEST_TAG = UrnUtils.getUrn("urn:li:tag:Legacy");

    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                Map.of("EDIT_ENTITY_TAGS", Set.of(TEST_ENTITY_1))));

    assertTrue(
        AuthUtil.isAPIAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_TAG),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE,
            UPDATE),
        "Expected EDIT_ENTITY_TAGS to authorize tag modifications without EDIT_ENTITY");

    assertFalse(
        AuthUtil.isAPIAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_TAG),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE,
            UPDATE),
        "Expected user without tag privileges to be denied");

    assertTrue(
        AuthUtil.isAPIAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            TEST_ENTITY_1,
            Collections.emptyList(),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE,
            UPDATE),
        "Expected empty tag list to skip authorization");

    Authorizer datasetColTagsAuthorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                Map.of("EDIT_DATASET_COL_TAGS", Set.of(TEST_ENTITY_1))));

    assertTrue(
        AuthUtil.isAPIAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_A, datasetColTagsAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_TAG),
            PoliciesConfig.EDIT_DATASET_COL_TAGS_PRIVILEGE,
            UPDATE),
        "Expected EDIT_DATASET_COL_TAGS to authorize dataset column tag modifications");
  }

  @Test
  public void testIsAuthorizedForTagModification() {
    final Urn TEST_TAG = UrnUtils.getUrn("urn:li:tag:Legacy");

    Authorizer editEntityAuthorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(), Map.of("EDIT_ENTITY", Set.of(TEST_ENTITY_1))));

    assertTrue(
        AuthUtil.isAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_A, editEntityAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_TAG),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE),
        "Expected EDIT_ENTITY to authorize tag modifications");

    assertTrue(
        AuthUtil.isAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_B, editEntityAuthorizer),
            TEST_ENTITY_1,
            Collections.emptyList(),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE),
        "Expected empty tag list to skip authorization");

    Authorizer editEntityTagsAuthorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                Map.of("EDIT_ENTITY_TAGS", Set.of(TEST_ENTITY_1))));

    assertTrue(
        AuthUtil.isAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_A, editEntityTagsAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_TAG),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE),
        "Expected EDIT_ENTITY_TAGS to authorize tag modifications without EDIT_ENTITY");

    assertFalse(
        AuthUtil.isAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_B, editEntityTagsAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_TAG),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE),
        "Expected user without tag privileges to be denied");
  }

  @Test
  public void testTagModificationPrivilege() {
    Urn datasetUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,test,PROD)");
    Urn dataFlowUrn = UrnUtils.getUrn("urn:li:dataFlow:(urn:li:dataPlatform:airflow,flow,PROD)");

    assertEquals(
        PoliciesConfig.EDIT_DATASET_COL_TAGS_PRIVILEGE,
        AuthUtil.tagModificationPrivilege(datasetUrn, true));
    assertEquals(
        PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE,
        AuthUtil.tagModificationPrivilege(datasetUrn, false));
    assertEquals(
        PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE,
        AuthUtil.tagModificationPrivilege(dataFlowUrn, true));
  }

  @Test
  public void testTagModificationPrivilegeGroup() {
    assertEquals(
        AuthUtil.tagModificationPrivilegeGroup(
            TEST_ENTITY_1, UPDATE, PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(List.of("EDIT_ENTITY")),
                new ConjunctivePrivilegeGroup(List.of("EDIT_ENTITY_TAGS")))));

    assertEquals(
        AuthUtil.tagModificationPrivilegeGroup(
            TEST_ENTITY_1, UPDATE, PoliciesConfig.EDIT_DATASET_COL_TAGS_PRIVILEGE),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(List.of("EDIT_ENTITY")),
                new ConjunctivePrivilegeGroup(List.of("EDIT_DATASET_COL_TAGS")))));
  }

  @Test
  public void testIsAPIAuthorizedForStructuredPropertyModification() {
    final Urn TEST_PROPERTY = UrnUtils.getUrn("urn:li:structuredProperty:test1");

    Authorizer mockAuthorizer =
        mockAuthorizer(
            Map.of(
                TEST_AUTH_A.getActor().toUrnStr(),
                Map.of("EDIT_ENTITY_PROPERTIES", Set.of(TEST_ENTITY_1))));

    assertTrue(
        AuthUtil.isAPIAuthorizedForStructuredPropertyModification(
            TestAuthSession.from(TEST_AUTH_A, mockAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_PROPERTY),
            UPDATE),
        "Expected EDIT_ENTITY_PROPERTIES to authorize structured property modifications without EDIT_ENTITY");

    assertFalse(
        AuthUtil.isAPIAuthorizedForStructuredPropertyModification(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            TEST_ENTITY_1,
            List.of(TEST_PROPERTY),
            UPDATE),
        "Expected user without property privileges to be denied");

    assertTrue(
        AuthUtil.isAPIAuthorizedForStructuredPropertyModification(
            TestAuthSession.from(TEST_AUTH_B, mockAuthorizer),
            TEST_ENTITY_1,
            Collections.emptyList(),
            UPDATE),
        "Expected empty property list to skip authorization");
  }

  @Test
  public void testSchemaFieldWriteAcceptsDatasetOrSchemaFieldPolicy() {
    final Urn dataset = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)");
    final Urn field =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD),col_a)");
    final Urn otherField =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD),col_b)");
    final Urn property = UrnUtils.getUrn("urn:li:structuredProperty:certifier");
    final Urn tag = UrnUtils.getUrn("urn:li:tag:Legacy");
    String actor = TEST_AUTH_A.getActor().toUrnStr();

    Authorizer datasetProperties =
        mockAuthorizer(Map.of(actor, Map.of("EDIT_DATASET_COL_PROPERTIES", Set.of(dataset))));
    assertTrue(
        AuthUtil.isAPIAuthorizedForStructuredPropertyModification(
            TestAuthSession.from(TEST_AUTH_A, datasetProperties), field, List.of(property), UPDATE),
        "Expected a column-properties grant on the parent dataset to allow the schema field write");

    Authorizer fieldEntity = mockAuthorizer(Map.of(actor, Map.of("EDIT_ENTITY", Set.of(field))));
    assertTrue(
        AuthUtil.isAPIAuthorizedForStructuredPropertyModification(
            TestAuthSession.from(TEST_AUTH_A, fieldEntity), field, List.of(property), UPDATE),
        "Expected Edit Entity on the schema field to allow the property write");
    assertTrue(
        AuthUtil.isAuthorizedForStructuredPropertyModification(
            TestAuthSession.from(TEST_AUTH_A, fieldEntity), field, List.of(property), UPDATE),
        "Expected the GraphQL check to accept the schema field policy");
    assertTrue(
        AuthUtil.isCoarseSubResourceWriteAuthorized(
            TestAuthSession.from(TEST_AUTH_A, fieldEntity),
            ChangeType.UPSERT,
            field,
            Constants.STRUCTURED_PROPERTIES_ASPECT_NAME,
            true),
        "Expected the ingest gate to accept the schema field policy");

    Authorizer otherFieldEntity =
        mockAuthorizer(Map.of(actor, Map.of("EDIT_ENTITY", Set.of(otherField))));
    assertFalse(
        AuthUtil.isAPIAuthorizedForStructuredPropertyModification(
            TestAuthSession.from(TEST_AUTH_A, otherFieldEntity), field, List.of(property), UPDATE),
        "Expected a policy on a different schema field to deny the write");
    assertFalse(
        AuthUtil.isCoarseSubResourceWriteAuthorized(
            TestAuthSession.from(TEST_AUTH_A, otherFieldEntity),
            ChangeType.UPSERT,
            field,
            Constants.STRUCTURED_PROPERTIES_ASPECT_NAME,
            true),
        "Expected the ingest gate to deny a policy on a different schema field");

    Authorizer fieldTags = mockAuthorizer(Map.of(actor, Map.of("EDIT_ENTITY_TAGS", Set.of(field))));
    assertTrue(
        AuthUtil.isAPIAuthorizedForTagModification(
            TestAuthSession.from(TEST_AUTH_A, fieldTags),
            field,
            List.of(tag),
            PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE,
            UPDATE),
        "Expected Edit Entity Tags on the schema field to allow the tag write");
    assertTrue(
        AuthUtil.isCoarseSubResourceWriteAuthorized(
            TestAuthSession.from(TEST_AUTH_A, fieldTags),
            ChangeType.UPSERT,
            field,
            Constants.GLOBAL_TAGS_ASPECT_NAME,
            true),
        "Expected the ingest gate to accept a schema field tag policy");
  }

  @Test
  public void testStructuredPropertyModificationPrivilegeGroup() {
    assertEquals(
        AuthUtil.structuredPropertyModificationPrivilegeGroup(TEST_ENTITY_1, UPDATE),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(List.of("EDIT_ENTITY")),
                new ConjunctivePrivilegeGroup(List.of("EDIT_ENTITY_PROPERTIES")))));
    assertEquals(
        AuthUtil.structuredPropertyModificationPrivilegeGroup(TEST_ENTITY_1, CREATE),
        new DisjunctivePrivilegeGroup(
            List.of(
                new ConjunctivePrivilegeGroup(List.of("CREATE_ENTITY")),
                new ConjunctivePrivilegeGroup(List.of("EDIT_ENTITY")))),
        "A create does not add Edit Entity Properties");
  }

  @Test
  public void testIsAPIAuthorizedSkipsWhenRestApiAuthorizationDisabled() throws Exception {
    final Urn TEST_TAG = UrnUtils.getUrn("urn:li:tag:Legacy");
    boolean previous = getRestApiAuthorizationEnabled();
    setRestApiAuthorizationEnabled(false);
    try {
      assertTrue(
          AuthUtil.isAPIAuthorizedForTagModification(
              TestAuthSession.from(TEST_AUTH_B, mock(Authorizer.class)),
              TEST_ENTITY_1,
              List.of(TEST_TAG),
              PoliciesConfig.EDIT_ENTITY_TAGS_PRIVILEGE,
              UPDATE),
          "Expected REST API authorization disabled to bypass tag checks");
    } finally {
      setRestApiAuthorizationEnabled(previous);
    }
  }

  private static boolean getRestApiAuthorizationEnabled() {
    return AuthUtil.isRestApiAuthorizationEnabled();
  }

  private static void setRestApiAuthorizationEnabled(boolean enabled) throws Exception {
    Field field = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    field.setAccessible(true);
    field.setBoolean(null, enabled);
  }

  private Authorizer mockAuthorizer(Map<String, Map<String, Set<Urn>>> allowActorPrivUrn) {
    Authorizer authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any()))
        .thenAnswer(
            args -> {
              AuthorizationRequest req = args.getArgument(0);
              String actorUrn = req.getActorUrn();
              String priv = req.getPrivilege();

              if (!allowActorPrivUrn.containsKey(actorUrn)) {
                return new AuthorizationResult(
                    req, AuthorizationResult.Type.DENY, String.format("Actor %s denied", actorUrn));
              }

              Map<String, Set<Urn>> privMap = allowActorPrivUrn.get(actorUrn);
              if (!privMap.containsKey(priv)) {
                return new AuthorizationResult(
                    req, AuthorizationResult.Type.DENY, String.format("Privilege %s denied", priv));
              }

              if (req.getResourceSpec().isPresent()) {
                Urn entityUrn = UrnUtils.getUrn(req.getResourceSpec().get().getEntity());
                Set<Urn> resources = privMap.get(priv);
                if (!resources.contains(entityUrn)) {
                  return new AuthorizationResult(
                      req,
                      AuthorizationResult.Type.DENY,
                      String.format("Entity %s denied", entityUrn));
                }
              }

              return new AuthorizationResult(req, AuthorizationResult.Type.ALLOW, "Allowed");
            });
    return authorizer;
  }
}
