package com.datahub.authorization;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.authorization.PoliciesConfig.ACTIVE_POLICY_STATE;
import static com.linkedin.metadata.authorization.PoliciesConfig.INACTIVE_POLICY_STATE;
import static com.linkedin.metadata.authorization.PoliciesConfig.METADATA_POLICY_TYPE;
import static com.linkedin.metadata.authorization.PoliciesConfig.PLATFORM_POLICY_TYPE;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.group.GroupService;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.container.Container;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.domain.DomainProperties;
import com.linkedin.domain.Domains;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.identity.GroupMembership;
import com.linkedin.identity.RoleMembership;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.authorization.ApiGroup;
import com.linkedin.metadata.authorization.ApiOperation;
import com.linkedin.metadata.authorization.DomainWriteAuthorizationUtils;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.graph.GraphClient;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.cache.EntityGraphCache;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.policy.DataHubActorFilter;
import com.linkedin.policy.DataHubPolicyInfo;
import com.linkedin.policy.DataHubResourceFilter;
import com.linkedin.policy.PolicyMatchCondition;
import com.linkedin.policy.PolicyMatchCriterion;
import com.linkedin.policy.PolicyMatchCriterionArray;
import com.linkedin.policy.PolicyMatchFilter;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.ActorContext;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.metadata.context.ServicesRegistryContext;
import io.datahubproject.metadata.context.ValidationContext;
import io.datahubproject.test.metadata.context.TestAuthSession;
import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DataHubAuthorizerTest {

  public static final String DATAHUB_SYSTEM_CLIENT_ID = "__datahub_system";

  private static final Urn PARENT_DOMAIN_URN = UrnUtils.getUrn("urn:li:domain:parent");
  private static final Urn CHILD_DOMAIN_URN = UrnUtils.getUrn("urn:li:domain:child");

  private static final Urn PARENT_CONTAINER_URN = UrnUtils.getUrn("urn:li:container:parent");
  private static final Urn CHILD_CONTAINER_URN = UrnUtils.getUrn("urn:li:container:child");

  private static final Urn USER_WITH_ADMIN_ROLE =
      UrnUtils.getUrn("urn:li:corpuser:user-with-admin");
  // A user with no configured policies, exercising only the default self policies.
  private static final Urn SELF_USER = UrnUtils.getUrn("urn:li:corpuser:selfUser");
  private static final Urn USER_WITH_DOMAIN_ACCESS =
      UrnUtils.getUrn("urn:li:corpuser:domainAccessUser");
  private static final Urn USER_WITH_CONTAINER_ACCESS =
      UrnUtils.getUrn("urn:li:corpuser:containerAccessUser");
  private static final Urn USER_WITH_DOMAIN_AND_CONTAINER_ACCESS =
      UrnUtils.getUrn("urn:li:corpuser:domainAndContainerAccessUser");

  private static final Urn RESOURCE_WITH_DOMAIN = UrnUtils.getUrn("urn:li:dataset:testDomain");
  private static final Urn RESOURCE_WITH_CONTAINER =
      UrnUtils.getUrn("urn:li:dataset:testContainer");
  private static final Urn RESOURCE_WITH_DOMAIN_AND_CONTAINER =
      UrnUtils.getUrn("urn:li:dataset:testDomainContainer");
  private static final Urn INSTANCE_SCOPED_USER =
      UrnUtils.getUrn("urn:li:corpuser:instanceScopedWriter");
  private static final Urn EXISTING_CONTAINER_URN = UrnUtils.getUrn("urn:li:container:existing");
  private static final Urn OWNED_RESOURCE = UrnUtils.getUrn("urn:li:dataset:testOwned");
  private static final Urn RESOURCE_OWNER = UrnUtils.getUrn("urn:li:corpuser:user3");
  private static final String STORED_INSTANCE =
      "urn:li:dataPlatformInstance:(urn:li:dataPlatform:mysql,instance_a)";

  private SystemEntityClient _entityClient;
  private GroupService _groupService;
  private DataHubAuthorizer _dataHubAuthorizer;
  private OperationContext systemOpContext;

  @BeforeMethod
  public void setupTest() throws Exception {
    _entityClient = mock(SystemEntityClient.class);
    _groupService =
        new GroupService(
            _entityClient,
            mock(EntityService.class),
            mock(GraphClient.class),
            mock(GraphService.class));

    // Init mocks.
    final Urn activePolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:0");
    final DataHubPolicyInfo activePolicy =
        createDataHubPolicyInfo(true, ImmutableList.of("EDIT_ENTITY_TAGS"), null);
    final EnvelopedAspectMap activeAspectMap = new EnvelopedAspectMap();
    activeAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(activePolicy.data())));

    final Urn inactivePolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:1");
    final DataHubPolicyInfo inactivePolicy =
        createDataHubPolicyInfo(false, ImmutableList.of("EDIT_ENTITY_OWNERS"), null);
    final EnvelopedAspectMap inactiveAspectMap = new EnvelopedAspectMap();
    inactiveAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(inactivePolicy.data())));

    final Urn parentDomainPolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:2");
    final DataHubPolicyInfo parentDomainPolicy =
        createDataHubPolicyInfoFor(
            true,
            ImmutableList.of("PARENT_DOMAIN_PRIVILEGE"),
            PARENT_DOMAIN_URN,
            null,
            USER_WITH_DOMAIN_ACCESS);
    final EnvelopedAspectMap parentDomainPolicyAspectMap = new EnvelopedAspectMap();
    parentDomainPolicyAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(parentDomainPolicy.data())));

    final Urn parentDomainPolicyCloneUrn = Urn.createFromString("urn:li:dataHubPolicy:22");

    final Urn childDomainPolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:3");
    final DataHubPolicyInfo childDomainPolicy =
        createDataHubPolicyInfoFor(
            true,
            ImmutableList.of("CHILD_DOMAIN_PRIVILEGE"),
            CHILD_DOMAIN_URN,
            null,
            USER_WITH_DOMAIN_ACCESS);
    final EnvelopedAspectMap childDomainPolicyAspectMap = new EnvelopedAspectMap();
    childDomainPolicyAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(childDomainPolicy.data())));

    final Urn parentContainerPolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:4");
    final DataHubPolicyInfo parentContainerPolicy =
        createDataHubPolicyInfoFor(
            true,
            ImmutableList.of("PARENT_CONTAINER_PRIVILEGE"),
            null,
            PARENT_CONTAINER_URN,
            USER_WITH_CONTAINER_ACCESS);
    final EnvelopedAspectMap parentContainerPolicyAspectMap = new EnvelopedAspectMap();
    parentContainerPolicyAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(parentContainerPolicy.data())));

    final Urn parentContainerPolicyCloneUrn = Urn.createFromString("urn:li:dataHubPolicy:44");

    final Urn childContainerPolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:5");
    final DataHubPolicyInfo childContainerPolicy =
        createDataHubPolicyInfoFor(
            true,
            ImmutableList.of("CHILD_CONTAINER_PRIVILEGE"),
            null,
            CHILD_CONTAINER_URN,
            USER_WITH_CONTAINER_ACCESS);
    final EnvelopedAspectMap childContainerPolicyAspectMap = new EnvelopedAspectMap();
    childContainerPolicyAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(childContainerPolicy.data())));

    final Urn domainAndContainerPolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:6");
    final DataHubPolicyInfo domainAndContainerPolicy =
        createDataHubPolicyInfoFor(
            true,
            ImmutableList.of("DOMAIN_AND_CONTAINER_PRIVILEGE"),
            CHILD_DOMAIN_URN,
            CHILD_CONTAINER_URN,
            USER_WITH_DOMAIN_AND_CONTAINER_ACCESS);

    final EnvelopedAspectMap domainAndContainerPolicyAspectMap = new EnvelopedAspectMap();
    domainAndContainerPolicyAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(domainAndContainerPolicy.data())));

    final Urn adminPolicyUrn = Urn.createFromString("urn:li:dataHubPolicy:7");
    final DataHubActorFilter actorFilter = new DataHubActorFilter();
    actorFilter.setRoles(
        new UrnArray(ImmutableList.of(Urn.createFromString("urn:li:dataHubRole:Admin"))));
    final DataHubPolicyInfo adminPolicy =
        createDataHubPolicyInfoFor(
            true, ImmutableList.of("EDIT_USER_PROFILE"), null, null, actorFilter);
    final EnvelopedAspectMap adminPolicyAspectMap = new EnvelopedAspectMap();
    adminPolicyAspectMap.put(
        DATAHUB_POLICY_INFO_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(adminPolicy.data())));

    final ScrollResult policySearchResult1 =
        new ScrollResult()
            .setScrollId("1")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(activePolicyUrn))));

    final ScrollResult policySearchResult2 =
        new ScrollResult()
            .setScrollId("2")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(inactivePolicyUrn))));

    final ScrollResult policySearchResult3 =
        new ScrollResult()
            .setScrollId("3")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(parentDomainPolicyUrn))));

    final ScrollResult policySearchResult4 =
        new ScrollResult()
            .setScrollId("4")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(childDomainPolicyUrn))));

    final ScrollResult policySearchResult5 =
        new ScrollResult()
            .setScrollId("5")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(parentDomainPolicyCloneUrn))));

    final ScrollResult policySearchResult6 =
        new ScrollResult()
            .setScrollId("6")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(parentContainerPolicyUrn))));

    final ScrollResult policySearchResult7 =
        new ScrollResult()
            .setScrollId("7")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(childContainerPolicyUrn))));

    final ScrollResult policySearchResult8 =
        new ScrollResult()
            .setScrollId("8")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(parentContainerPolicyCloneUrn))));

    final ScrollResult policySearchResult9 =
        new ScrollResult()
            .setScrollId("9")
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(domainAndContainerPolicyUrn))));

    final ScrollResult policySearchResult10 =
        new ScrollResult()
            .setNumEntities(10)
            .setEntities(
                new SearchEntityArray(
                    ImmutableList.of(new SearchEntity().setEntity(adminPolicyUrn))));

    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            isNull(),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult1);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("1"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult2);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("2"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult3);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("3"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult4);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("4"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult5);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("5"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult6);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("6"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult7);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("7"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult8);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("8"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult9);
    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            nullable(Filter.class),
            eq("9"),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(policySearchResult10);

    when(_entityClient.batchGetV2(
            any(OperationContext.class), eq(POLICY_ENTITY_NAME), any(), anySet()))
        .thenAnswer(
            args -> {
              Set<Urn> inputUrns = args.getArgument(2);
              Urn urn = inputUrns.stream().findFirst().get();

              switch (urn.toString()) {
                case "urn:li:dataHubPolicy:0":
                  return Map.of(
                      activePolicyUrn,
                      new EntityResponse().setUrn(activePolicyUrn).setAspects(activeAspectMap));
                case "urn:li:dataHubPolicy:1":
                  return Map.of(
                      inactivePolicyUrn,
                      new EntityResponse().setUrn(inactivePolicyUrn).setAspects(inactiveAspectMap));
                case "urn:li:dataHubPolicy:2":
                  return Map.of(
                      parentDomainPolicyUrn,
                      new EntityResponse()
                          .setUrn(parentDomainPolicyUrn)
                          .setAspects(parentDomainPolicyAspectMap));
                case "urn:li:dataHubPolicy:22":
                  return Map.of(
                      parentDomainPolicyCloneUrn,
                      new EntityResponse()
                          .setUrn(parentDomainPolicyCloneUrn)
                          .setAspects(parentDomainPolicyAspectMap));
                case "urn:li:dataHubPolicy:3":
                  return Map.of(
                      childDomainPolicyUrn,
                      new EntityResponse()
                          .setUrn(childDomainPolicyUrn)
                          .setAspects(childDomainPolicyAspectMap));
                case "urn:li:dataHubPolicy:4":
                  return Map.of(
                      parentContainerPolicyUrn,
                      new EntityResponse()
                          .setUrn(parentContainerPolicyUrn)
                          .setAspects(parentContainerPolicyAspectMap));
                case "urn:li:dataHubPolicy:44":
                  return Map.of(
                      parentContainerPolicyCloneUrn,
                      new EntityResponse()
                          .setUrn(parentContainerPolicyCloneUrn)
                          .setAspects(parentContainerPolicyAspectMap));
                case "urn:li:dataHubPolicy:5":
                  return Map.of(
                      childContainerPolicyUrn,
                      new EntityResponse()
                          .setUrn(childContainerPolicyUrn)
                          .setAspects(childContainerPolicyAspectMap));
                case "urn:li:dataHubPolicy:6":
                  return Map.of(
                      domainAndContainerPolicyUrn,
                      new EntityResponse()
                          .setUrn(domainAndContainerPolicyUrn)
                          .setAspects(domainAndContainerPolicyAspectMap));
                case "urn:li:dataHubPolicy:7":
                  return Map.of(
                      adminPolicyUrn,
                      new EntityResponse().setUrn(adminPolicyUrn).setAspects(adminPolicyAspectMap));
                default:
                  throw new IllegalStateException();
              }
            });

    final List<Urn> userUrns =
        ImmutableList.of(
            Urn.createFromString("urn:li:corpuser:user3"),
            Urn.createFromString("urn:li:corpuser:user4"));
    final List<Urn> groupUrns =
        ImmutableList.of(
            Urn.createFromString("urn:li:corpGroup:group3"),
            Urn.createFromString("urn:li:corpGroup:group4"));
    EntityResponse ownershipResponse = new EntityResponse();
    EnvelopedAspectMap ownershipAspectMap = new EnvelopedAspectMap();
    ownershipAspectMap.put(
        OWNERSHIP_ASPECT_NAME,
        new EnvelopedAspect()
            .setValue(
                new com.linkedin.entity.Aspect(createOwnershipAspect(userUrns, groupUrns).data())));
    ownershipResponse.setAspects(ownershipAspectMap);
    when(_entityClient.getV2(
            any(OperationContext.class),
            any(),
            any(),
            eq(Collections.singleton(OWNERSHIP_ASPECT_NAME))))
        .thenReturn(ownershipResponse);

    // Mocks to get domains on a resource
    when(_entityClient.getV2(
            any(OperationContext.class),
            any(),
            argThat(Set.of(RESOURCE_WITH_DOMAIN, RESOURCE_WITH_DOMAIN_AND_CONTAINER)::contains),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME))))
        .thenReturn(createDomainsResponse(CHILD_DOMAIN_URN));

    // Mocks to get parent domains on a domain
    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(CHILD_DOMAIN_URN)),
            eq(Collections.singleton(DOMAIN_PROPERTIES_ASPECT_NAME))))
        .thenReturn(createDomainPropertiesBatchResponse(PARENT_DOMAIN_URN));

    // Mocks to reach the stopping point on domain parents
    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(PARENT_DOMAIN_URN)),
            eq(Collections.singleton(DOMAIN_PROPERTIES_ASPECT_NAME))))
        .thenReturn(createDomainPropertiesBatchResponse(null));

    // Mocks to get containers on a resource
    when(_entityClient.getV2(
            any(OperationContext.class),
            any(),
            argThat(Set.of(RESOURCE_WITH_CONTAINER, RESOURCE_WITH_DOMAIN_AND_CONTAINER)::contains),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME))))
        .thenReturn(createContainerResponse(CHILD_CONTAINER_URN));

    // Mocks to get parent container of a container
    when(_entityClient.getV2(
            any(OperationContext.class),
            any(),
            eq(CHILD_CONTAINER_URN),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME))))
        .thenReturn(createContainerResponse(PARENT_CONTAINER_URN));

    // Mocks to reach the stopping point on container parent
    when(_entityClient.getV2(
            any(OperationContext.class),
            any(),
            eq(PARENT_CONTAINER_URN),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME))))
        .thenReturn(null);

    // Mocks to reach role membership for a user urn
    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(USER_WITH_ADMIN_ROLE)),
            eq(
                ImmutableSet.of(
                    ROLE_MEMBERSHIP_ASPECT_NAME,
                    GROUP_MEMBERSHIP_ASPECT_NAME,
                    NATIVE_GROUP_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createRoleMembershipBatchResponse(
                USER_WITH_ADMIN_ROLE, UrnUtils.getUrn("urn:li:dataHubRole:Admin")));

    final Authentication systemAuthentication =
        new Authentication(new Actor(ActorType.USER, DATAHUB_SYSTEM_CLIENT_ID), "");
    systemOpContext =
        OperationContext.asSystem(
            OperationContextConfig.builder().build(),
            systemAuthentication,
            mock(EntityRegistry.class),
            mock(ServicesRegistryContext.class),
            SearchContext.EMPTY,
            createRetrieverContextWithDomainHierarchy(),
            mock(ValidationContext.class),
            null,
            true);

    _dataHubAuthorizer =
        new DataHubAuthorizer(
            systemOpContext,
            _entityClient,
            _groupService,
            10,
            10,
            DataHubAuthorizer.AuthorizationMode.DEFAULT,
            1 // force pagination logic
            );
    _dataHubAuthorizer.init(
        Collections.emptyMap(), createAuthorizerContext(systemOpContext, _entityClient));
    _dataHubAuthorizer.invalidateCache();
    Thread.sleep(500); // Sleep so the runnable can execute. (not ideal)
  }

  @Test
  public void testSystemAuthentication() throws Exception {

    // Validate that the System Actor is authorized, even if there is no policy.

    EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:test");

    AuthorizationRequest request =
        new AuthorizationRequest(
            new Actor(ActorType.USER, DATAHUB_SYSTEM_CLIENT_ID).toUrnStr(),
            "EDIT_ENTITY_TAGS",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testSystemEntityApisRequirePlatformPrivileges() throws Exception {
    // dataHubConnection needs MANAGE_CONNECTIONS, and dataHubRetention and dataHubUpgrade need
    // MANAGE_SYSTEM_OPERATIONS, through the entity APIs.
    // A user whose metadata policy grants the default entity privileges on all resources is
    // denied; it would be allowed if these types fell back to the default ENTITY privileges.
    final Urn metadataEditor = UrnUtils.getUrn("urn:li:corpuser:metadataEditor");
    final Urn systemOperator = UrnUtils.getUrn("urn:li:corpuser:systemOperator");
    final Urn connectionManager = UrnUtils.getUrn("urn:li:corpuser:connectionManager");

    final DataHubPolicyInfo editorPolicy = new DataHubPolicyInfo();
    editorPolicy.setType(METADATA_POLICY_TYPE);
    editorPolicy.setState(ACTIVE_POLICY_STATE);
    editorPolicy.setDisplayName("Edit all entities");
    editorPolicy.setDescription("Default entity privileges on all resources");
    editorPolicy.setEditable(true);
    editorPolicy.setPrivileges(
        new StringArray(
            List.of(
                "VIEW_ENTITY_PAGE",
                "GET_ENTITY_PRIVILEGE",
                "EDIT_ENTITY",
                "CREATE_ENTITY",
                "DELETE_ENTITY")));
    editorPolicy.setActors(
        new DataHubActorFilter().setUsers(new UrnArray(List.of(metadataEditor))));
    editorPolicy.setResources(new DataHubResourceFilter().setAllResources(true));

    final DataHubPolicyInfo operatorPolicy = new DataHubPolicyInfo();
    operatorPolicy.setType(PLATFORM_POLICY_TYPE);
    operatorPolicy.setState(ACTIVE_POLICY_STATE);
    operatorPolicy.setDisplayName("System operations");
    operatorPolicy.setDescription("Manage system operations");
    operatorPolicy.setEditable(true);
    operatorPolicy.setPrivileges(
        new StringArray(List.of(PoliciesConfig.MANAGE_SYSTEM_OPERATIONS_PRIVILEGE.getType())));
    operatorPolicy.setActors(
        new DataHubActorFilter().setUsers(new UrnArray(List.of(systemOperator))));

    final DataHubPolicyInfo connectionPolicy = new DataHubPolicyInfo();
    connectionPolicy.setType(PLATFORM_POLICY_TYPE);
    connectionPolicy.setState(ACTIVE_POLICY_STATE);
    connectionPolicy.setDisplayName("Connections");
    connectionPolicy.setDescription("Manage connections");
    connectionPolicy.setEditable(true);
    connectionPolicy.setPrivileges(
        new StringArray(List.of(PoliciesConfig.MANAGE_CONNECTIONS_PRIVILEGE.getType())));
    connectionPolicy.setActors(
        new DataHubActorFilter().setUsers(new UrnArray(List.of(connectionManager))));

    final Map<Urn, DataHubPolicyInfo> policies =
        Map.of(
            UrnUtils.getUrn("urn:li:dataHubPolicy:editor"), editorPolicy,
            UrnUtils.getUrn("urn:li:dataHubPolicy:operator"), operatorPolicy,
            UrnUtils.getUrn("urn:li:dataHubPolicy:connections"), connectionPolicy);

    final SystemEntityClient entityClient = mock(SystemEntityClient.class);
    when(entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of(POLICY_ENTITY_NAME)),
            eq(""),
            nullable(Filter.class),
            isNull(),
            isNull(),
            anyList(),
            anyInt()))
        .thenReturn(
            new ScrollResult()
                .setNumEntities(policies.size())
                .setEntities(
                    new SearchEntityArray(
                        policies.keySet().stream()
                            .map(urn -> new SearchEntity().setEntity(urn))
                            .toList())));
    when(entityClient.batchGetV2(
            any(OperationContext.class), eq(POLICY_ENTITY_NAME), anySet(), anySet()))
        .thenAnswer(
            args -> {
              Set<Urn> requested = args.getArgument(2);
              Map<Urn, EntityResponse> responses = new HashMap<>();
              for (Urn urn : requested) {
                EnvelopedAspectMap aspects = new EnvelopedAspectMap();
                aspects.put(
                    DATAHUB_POLICY_INFO_ASPECT_NAME,
                    new EnvelopedAspect().setValue(new Aspect(policies.get(urn).data())));
                responses.put(urn, new EntityResponse().setUrn(urn).setAspects(aspects));
              }
              return responses;
            });

    final DataHubAuthorizer authorizer =
        new DataHubAuthorizer(
            systemOpContext,
            entityClient,
            _groupService,
            10,
            10,
            DataHubAuthorizer.AuthorizationMode.DEFAULT,
            10);
    authorizer.init(Collections.emptyMap(), createAuthorizerContext(systemOpContext, entityClient));
    authorizer.invalidateCache();
    Thread.sleep(500); // Sleep so the policy refresh can execute. (not ideal)

    final AuthorizationSession editorSession =
        TestAuthSession.from(
            new Authentication(new Actor(ActorType.USER, metadataEditor.getId()), ""), authorizer);
    final AuthorizationSession operatorSession =
        TestAuthSession.from(
            new Authentication(new Actor(ActorType.USER, systemOperator.getId()), ""), authorizer);
    final AuthorizationSession connectionSession =
        TestAuthSession.from(
            new Authentication(new Actor(ActorType.USER, connectionManager.getId()), ""),
            authorizer);
    final AuthorizationSession systemSession =
        TestAuthSession.from(
            new Authentication(new Actor(ActorType.USER, DATAHUB_SYSTEM_CLIENT_ID), ""),
            authorizer);
    final List<ChangeType> writes =
        List.of(ChangeType.UPSERT, ChangeType.CREATE_ENTITY, ChangeType.DELETE);

    // AuthUtil only enforces the API privilege map when REST API authorization is enabled.
    final Field restApiAuthEnabled =
        AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    restApiAuthEnabled.setAccessible(true);
    final boolean previous = restApiAuthEnabled.getBoolean(null);
    restApiAuthEnabled.setBoolean(null, true);
    try {
      // Control: the editor policy is loaded and grants the default entity privileges.
      final Urn dataset = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,PROD)");
      assertTrue(
          AuthUtil.isAPIAuthorizedEntityUrns(editorSession, ApiOperation.READ, List.of(dataset)));
      assertEquals(
          AuthUtil.isAPIAuthorizedUrns(
              editorSession, ApiGroup.ENTITY, List.of(Pair.of(ChangeType.UPSERT, dataset))),
          Map.of(Pair.of(ChangeType.UPSERT, dataset), 200));

      // Each entity type, the session holding its required privilege, and one that does not.
      final List<List<Object>> cases =
          List.of(
              List.of(
                  UrnUtils.getUrn("urn:li:dataHubConnection:test-connection"),
                  connectionSession,
                  operatorSession),
              List.of(
                  UrnUtils.getUrn("urn:li:dataHubRetention:test-retention"),
                  operatorSession,
                  connectionSession),
              List.of(
                  UrnUtils.getUrn("urn:li:dataHubUpgrade:test-upgrade"),
                  operatorSession,
                  connectionSession));
      for (List<Object> testCase : cases) {
        final Urn urn = (Urn) testCase.get(0);
        final AuthorizationSession privilegedSession = (AuthorizationSession) testCase.get(1);
        final AuthorizationSession otherPlatformSession = (AuthorizationSession) testCase.get(2);
        assertFalse(
            AuthUtil.isAPIAuthorizedEntityUrns(editorSession, ApiOperation.READ, List.of(urn)),
            "Default entity privileges must not authorize reading " + urn);
        assertFalse(
            AuthUtil.isAPIAuthorizedEntityUrns(
                otherPlatformSession, ApiOperation.READ, List.of(urn)),
            "An unrelated platform privilege must not authorize reading " + urn);
        assertTrue(
            AuthUtil.isAPIAuthorizedEntityUrns(privilegedSession, ApiOperation.READ, List.of(urn)),
            "The mapped platform privilege should authorize reading " + urn);
        assertTrue(
            AuthUtil.isAPIAuthorizedEntityUrns(systemSession, ApiOperation.READ, List.of(urn)),
            "System actor should be able to read " + urn);
        for (ChangeType changeType : writes) {
          final List<Pair<ChangeType, Urn>> request = List.of(Pair.of(changeType, urn));
          assertEquals(
              AuthUtil.isAPIAuthorizedUrns(editorSession, ApiGroup.ENTITY, request),
              Map.of(Pair.of(changeType, urn), 403),
              "Default entity privileges must not authorize " + changeType + " on " + urn);
          assertEquals(
              AuthUtil.isAPIAuthorizedUrns(otherPlatformSession, ApiGroup.ENTITY, request),
              Map.of(Pair.of(changeType, urn), 403),
              "An unrelated platform privilege must not authorize " + changeType + " on " + urn);
          assertEquals(
              AuthUtil.isAPIAuthorizedUrns(privilegedSession, ApiGroup.ENTITY, request),
              Map.of(Pair.of(changeType, urn), 200),
              "The mapped platform privilege should authorize " + changeType + " on " + urn);
          assertEquals(
              AuthUtil.isAPIAuthorizedUrns(systemSession, ApiGroup.ENTITY, request),
              Map.of(Pair.of(changeType, urn), 200),
              "System actor should be able to " + changeType + " " + urn);
        }
      }
    } finally {
      restApiAuthEnabled.setBoolean(null, previous);
    }
  }

  @Test
  public void testAuthorizeGranted() throws Exception {

    EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:test");

    AuthorizationRequest request =
        new AuthorizationRequest(
            "urn:li:corpuser:test",
            "EDIT_ENTITY_TAGS",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testAuthorizeNotGranted() throws Exception {

    EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:test");

    // Policy for this privilege is inactive.
    AuthorizationRequest request =
        new AuthorizationRequest(
            "urn:li:corpuser:test",
            "EDIT_ENTITY_OWNERS",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);
  }

  @Test
  public void testDefaultSelfPolicyAllowsReadOnSelf() throws Exception {

    // No configured policy grants these; they come from the "View Self" default policy.
    for (String privilege : ImmutableList.of("VIEW_ENTITY_PAGE", "GET_ENTITY_PRIVILEGE")) {
      AuthorizationRequest request =
          new AuthorizationRequest(
              SELF_USER.toString(),
              privilege,
              Optional.of(selfEntitySpec()),
              Collections.emptyList());

      assertEquals(
          _dataHubAuthorizer.authorize(request).getType(),
          AuthorizationResult.Type.ALLOW,
          String.format("Expected the View Self default policy to grant %s on self", privilege));
    }
  }

  @Test
  public void testDefaultSelfPolicyDeniesWriteOnSelf() throws Exception {

    for (String privilege : ImmutableList.of("EDIT_ENTITY", "DELETE_ENTITY")) {
      AuthorizationRequest request =
          new AuthorizationRequest(
              SELF_USER.toString(),
              privilege,
              Optional.of(selfEntitySpec()),
              Collections.emptyList());

      assertEquals(
          _dataHubAuthorizer.authorize(request).getType(),
          AuthorizationResult.Type.DENY,
          String.format("Expected no default policy to grant %s on self", privilege));
    }
  }

  @Test
  public void testAllowAllMode() throws Exception {

    _dataHubAuthorizer.setMode(DataHubAuthorizer.AuthorizationMode.ALLOW_ALL);

    EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:test");

    // Policy for this privilege is inactive.
    AuthorizationRequest request =
        new AuthorizationRequest(
            "urn:li:corpuser:test",
            "EDIT_ENTITY_OWNERS",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testInvalidateCache() throws Exception {

    // First make sure that the default policies are as expected.
    EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:test");

    AuthorizationRequest request =
        new AuthorizationRequest(
            "urn:li:corpuser:test",
            "EDIT_ENTITY_TAGS",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);

    // Now init the mocks to return 0 policies.
    final ScrollResult emptyResult = new ScrollResult();
    emptyResult.setNumEntities(0);
    emptyResult.setEntities(new SearchEntityArray());

    when(_entityClient.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of("dataHubPolicy")),
            eq(""),
            isNull(),
            any(),
            any(),
            anyList(),
            anyInt()))
        .thenReturn(emptyResult);
    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            eq(POLICY_ENTITY_NAME),
            eq(Collections.emptySet()),
            eq(null)))
        .thenReturn(Collections.emptyMap());

    // Invalidate Cache.
    _dataHubAuthorizer.invalidateCache();
    Thread.sleep(500); // Sleep so the runnable can execute. (not ideal)

    // Now verify that invalidating the cache updates the policies by running the same authorization
    // request.
    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);
  }

  @Test
  public void testAuthorizedActorsActivePolicy() throws Exception {
    final AuthorizedActors actors =
        _dataHubAuthorizer.authorizedActors(
            "EDIT_ENTITY_TAGS", // Should be inside the active policy.
            Optional.of(new EntitySpec("dataset", "urn:li:dataset:1")));

    assertTrue(actors.isAllUsers());
    assertTrue(actors.isAllGroups());

    assertEquals(
        new HashSet<>(actors.getUsers()),
        ImmutableSet.of(
            Urn.createFromString("urn:li:corpuser:user1"),
            Urn.createFromString("urn:li:corpuser:user2"),
            Urn.createFromString("urn:li:corpuser:user3"),
            Urn.createFromString("urn:li:corpuser:user4")));

    assertEquals(
        new HashSet<>(actors.getGroups()),
        ImmutableSet.of(
            Urn.createFromString("urn:li:corpGroup:group1"),
            Urn.createFromString("urn:li:corpGroup:group2"),
            Urn.createFromString("urn:li:corpGroup:group3"),
            Urn.createFromString("urn:li:corpGroup:group4")));
  }

  @Test
  public void testAuthorizedRoleActivePolicy() throws Exception {
    final AuthorizedActors actors =
        _dataHubAuthorizer.authorizedActors(
            "EDIT_USER_PROFILE", // Should be inside the active policy.
            Optional.of(new EntitySpec("dataset", "urn:li:dataset:1")));

    assertFalse(actors.isAllUsers());
    assertFalse(actors.isAllGroups());
    assertEquals(new HashSet<>(actors.getUsers()), ImmutableSet.of());
    assertEquals(new HashSet<>(actors.getGroups()), ImmutableSet.of());
    assertEquals(
        new HashSet<>(actors.getRoles()),
        ImmutableSet.of(UrnUtils.getUrn("urn:li:dataHubRole:Admin")));
  }

  @Test
  public void testAuthorizationBasedOnRoleIsAllowed() {
    EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:test");

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_ADMIN_ROLE.toString(),
            "EDIT_USER_PROFILE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testAuthorizationOnDomainWithPrivilegeIsAllowed() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_ACCESS.toString(),
            "CHILD_DOMAIN_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
    verify(_entityClient, times(1))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_DOMAIN),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME)));
    // not checking ancestor domain resolution calls which happen through batchGetV2
  }

  @Test
  public void testAuthorizationOnDomainWithParentPrivilegeIsAllowed() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_ACCESS.toString(),
            "PARENT_DOMAIN_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
    verify(_entityClient, times(1))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_DOMAIN),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME)));
    // not checking ancestor domain resolution calls which happen through batchGetV2
  }

  @Test
  public void testAuthorizationOnDomainWithoutPrivilegeMatchIsDenied() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_ACCESS.toString(),
            "RANDOM_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);

    // domain resolver should not be invoked at all
    verify(_entityClient, times(0))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_DOMAIN),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME)));
  }

  @Test
  public void testAuthorizationOnDomainWithoutUserMatchIsDenied() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            "urn:li:corpuser:unauthorizedUser",
            "PARENT_DOMAIN_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);

    // The user does not match the actors of either domain-scoped policy, so the policy engine
    // short-circuits on the actor check and never resolves the resource's domain. Resolving the
    // domain for a policy that cannot apply to the requester would be wasted work.
    verify(_entityClient, times(0))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_DOMAIN),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME)));
  }

  @Test
  public void testAuthorizationWithActorScopedPolicyMapExcludesDecoyPolicies() throws Exception {
    // Session actor policies exclude domain-scoped policies for users not on the actor filter.
    // Passing that index on the request must skip evaluating decoy policies that remain in the
    // global privilege index.
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());
    Urn unauthorizedUser = UrnUtils.getUrn("urn:li:corpuser:unauthorizedUser");
    Map<String, List<RecordTemplate>> actorPoliciesByPrivilege =
        ActorContext.indexPoliciesByPrivilege(
            _dataHubAuthorizer.getActorPolicies(unauthorizedUser));

    AuthorizationRequest request =
        new AuthorizationRequest(
            unauthorizedUser.toString(),
            "PARENT_DOMAIN_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList(),
            actorPoliciesByPrivilege);

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);
    verify(_entityClient, times(0))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_DOMAIN),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME)));
  }

  @Test
  public void testAuthorizationWithActorScopedPolicyMapAllowsMatchingPolicy() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());
    Map<String, List<RecordTemplate>> actorPoliciesByPrivilege =
        ActorContext.indexPoliciesByPrivilege(
            _dataHubAuthorizer.getActorPolicies(USER_WITH_DOMAIN_ACCESS));

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_ACCESS.toString(),
            "CHILD_DOMAIN_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList(),
            actorPoliciesByPrivilege);

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
    verify(_entityClient, times(1))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_DOMAIN),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME)));
  }

  @Test
  public void testResourceResolvedOncePerRequestAcrossPrivilegeChecks() throws Exception {
    // Mirrors the per-result privilege fan-out: a single resource is authorized for several
    // privileges within one request. Sharing the request-scoped resolved-spec cache resolves the
    // resource's domain exactly once instead of once per check, while every decision is unchanged.
    // Without the shared cache each check re-resolves the domain (one getV2 per privilege).
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());
    Map<EntitySpec, ResolvedEntitySpec> requestCache = new HashMap<>();

    for (String privilege : ImmutableList.of("CHILD_DOMAIN_PRIVILEGE", "PARENT_DOMAIN_PRIVILEGE")) {
      assertEquals(
          _dataHubAuthorizer
              .authorize(
                  new AuthorizationRequest(
                      USER_WITH_DOMAIN_ACCESS.toString(),
                      privilege,
                      Optional.of(resourceSpec),
                      Collections.emptyList()),
                  requestCache)
              .getType(),
          AuthorizationResult.Type.ALLOW);
    }

    verify(_entityClient, times(1))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_DOMAIN),
            eq(Collections.singleton(DOMAINS_ASPECT_NAME)));
  }

  @Test
  public void testOwnersFetchedOncePerRequestAcrossPrivilegeChecks() throws Exception {
    Map<EntitySpec, ResolvedEntitySpec> requestCache =
        systemOpContext.getAuthorizationContext().getSessionResourceSpecCache();

    for (String privilege : ImmutableList.of("EDIT_ENTITY_TAGS", "EDIT_ENTITY_DOCS")) {
      assertEquals(
          _dataHubAuthorizer
              .authorize(ownerPolicyRequest(privilege), requestCache, systemOpContext)
              .getType(),
          AuthorizationResult.Type.ALLOW);
    }

    verify(_entityClient, times(1))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(OWNED_RESOURCE),
            eq(Collections.singleton(OWNERSHIP_ASPECT_NAME)));
  }

  @Test
  public void testOwnersNotCachedWithoutRequestScopedCache() throws Exception {
    for (String privilege : ImmutableList.of("EDIT_ENTITY_TAGS", "EDIT_ENTITY_DOCS")) {
      assertEquals(
          _dataHubAuthorizer.authorize(ownerPolicyRequest(privilege), new HashMap<>()).getType(),
          AuthorizationResult.Type.ALLOW);
    }

    verify(_entityClient, times(2))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(OWNED_RESOURCE),
            eq(Collections.singleton(OWNERSHIP_ASPECT_NAME)));
    assertTrue(systemOpContext.getAuthorizationContext().getSessionResourceOwnersCache().isEmpty());
  }

  @Test
  public void testFailedOwnersFetchIsNotCached() throws Exception {
    EnvelopedAspectMap ownershipAspectMap = new EnvelopedAspectMap();
    ownershipAspectMap.put(
        OWNERSHIP_ASPECT_NAME,
        new EnvelopedAspect()
            .setValue(
                new com.linkedin.entity.Aspect(
                    createOwnershipAspect(List.of(RESOURCE_OWNER), null).data())));
    when(_entityClient.getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(OWNED_RESOURCE),
            eq(Collections.singleton(OWNERSHIP_ASPECT_NAME))))
        .thenThrow(new RuntimeException("transient"))
        .thenReturn(new EntityResponse().setAspects(ownershipAspectMap));
    Map<EntitySpec, ResolvedEntitySpec> requestCache =
        systemOpContext.getAuthorizationContext().getSessionResourceSpecCache();

    assertEquals(
        _dataHubAuthorizer
            .authorize(ownerPolicyRequest("EDIT_ENTITY_TAGS"), requestCache, systemOpContext)
            .getType(),
        AuthorizationResult.Type.DENY);
    assertEquals(
        _dataHubAuthorizer
            .authorize(ownerPolicyRequest("EDIT_ENTITY_DOCS"), requestCache, systemOpContext)
            .getType(),
        AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testAuthorizationOnContainerWithPrivilegeIsAllowed() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_CONTAINER_ACCESS.toString(),
            "CHILD_CONTAINER_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
    verify(_entityClient, times(1))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_CONTAINER),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME)));
    // not checking ancestor container resolution calls which happen through aspectRetriever
  }

  @Test
  public void testAuthorizationOnContainerWithParentPrivilegeIsAllowed() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_CONTAINER_ACCESS.toString(),
            "PARENT_CONTAINER_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
    verify(_entityClient, times(1))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_CONTAINER),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME)));
    // not checking ancestor container resolution calls which happen through aspectRetriever
  }

  @Test
  public void testAuthorizationOnContainerWithoutPrivilegeMatchIsDenied() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_CONTAINER_ACCESS.toString(),
            "RANDOM_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);

    // container resolver should not be invoked at all
    verify(_entityClient, times(0))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_CONTAINER),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME)));
  }

  @Test
  public void testAuthorizationOnContainerWithoutUserMatchIsDenied() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            "urn:li:corpuser:unauthorizedUser",
            "PARENT_CONTAINER_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);

    // The user does not match the actors of either container-scoped policy, so the policy engine
    // short-circuits on the actor check and never resolves the resource's container hierarchy.
    // Walking the container parents for a policy that cannot apply to the requester would be wasted
    // work.
    verify(_entityClient, times(0))
        .getV2(
            any(OperationContext.class),
            eq("dataset"),
            eq(RESOURCE_WITH_CONTAINER),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME)));
    verify(_entityClient, times(0))
        .getV2(
            any(OperationContext.class),
            eq("container"),
            eq(CHILD_CONTAINER_URN),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME)));
    verify(_entityClient, times(0))
        .getV2(
            any(OperationContext.class),
            eq("container"),
            eq(PARENT_CONTAINER_URN),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME)));
  }

  @Test
  public void testContainerOnlyPolicyAllowsResourceWithDomainAndContainer() throws Exception {
    EntitySpec resourceSpec =
        new EntitySpec("dataset", RESOURCE_WITH_DOMAIN_AND_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_CONTAINER_ACCESS.toString(),
            "CHILD_CONTAINER_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testDomainOnlyPolicyAllowsResourceWithDomainAndContainer() throws Exception {
    EntitySpec resourceSpec =
        new EntitySpec("dataset", RESOURCE_WITH_DOMAIN_AND_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_ACCESS.toString(),
            "CHILD_DOMAIN_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testDomainAndContainerPolicyAllows() throws Exception {
    EntitySpec resourceSpec =
        new EntitySpec("dataset", RESOURCE_WITH_DOMAIN_AND_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_AND_CONTAINER_ACCESS.toString(),
            "DOMAIN_AND_CONTAINER_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testDomainAndContainerPolicyDoesNotAllowDomainResource() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_DOMAIN.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_AND_CONTAINER_ACCESS.toString(),
            "DOMAIN_AND_CONTAINER_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);
  }

  @Test
  public void testDomainAndContainerPolicyDoesNotAllowContainerResource() throws Exception {
    EntitySpec resourceSpec = new EntitySpec("dataset", RESOURCE_WITH_CONTAINER.toString());

    AuthorizationRequest request =
        new AuthorizationRequest(
            USER_WITH_DOMAIN_AND_CONTAINER_ACCESS.toString(),
            "DOMAIN_AND_CONTAINER_PRIVILEGE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.DENY);
  }

  @Test
  public void testAuthorizationGrantedBasedOnGroupRole() throws Exception {
    final EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:custom");

    final Urn userUrnWithoutPermissions = UrnUtils.getUrn("urn:li:corpuser:userWithoutRole");
    final Urn groupWithAdminPermission = UrnUtils.getUrn("urn:li:corpGroup:groupWithRole");
    final UrnArray groups = new UrnArray(List.of(groupWithAdminPermission));
    final GroupMembership groupMembership = new GroupMembership();
    groupMembership.setGroups(groups);

    // User has no role associated but is part of 1 group
    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(userUrnWithoutPermissions)),
            eq(
                ImmutableSet.of(
                    ROLE_MEMBERSHIP_ASPECT_NAME,
                    GROUP_MEMBERSHIP_ASPECT_NAME,
                    NATIVE_GROUP_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createEntityBatchResponse(
                userUrnWithoutPermissions, GROUP_MEMBERSHIP_ASPECT_NAME, groupMembership));

    // Group has a role
    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createRoleMembershipBatchResponse(
                groupWithAdminPermission, UrnUtils.getUrn("urn:li:dataHubRole:Admin")));

    // This request should only be valid for actor with the admin role.
    // Which the urn:li:corpuser:userWithoutRole does not have
    AuthorizationRequest request =
        new AuthorizationRequest(
            userUrnWithoutPermissions.toString(),
            "EDIT_USER_PROFILE",
            Optional.of(resourceSpec),
            Collections.emptyList());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testAuthorizationGrantedBasedOnSeededGroupMembershipSkipsUserFetch()
      throws Exception {
    final EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:custom");

    final Urn userUrnWithoutPermissions = UrnUtils.getUrn("urn:li:corpuser:userWithoutRole");
    final Urn groupWithAdminPermission = UrnUtils.getUrn("urn:li:corpGroup:groupWithRole");
    final UrnArray groups = new UrnArray(List.of(groupWithAdminPermission));
    final GroupMembership groupMembership = new GroupMembership();
    groupMembership.setGroups(groups);

    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(userUrnWithoutPermissions)),
            eq(
                ImmutableSet.of(
                    ROLE_MEMBERSHIP_ASPECT_NAME,
                    GROUP_MEMBERSHIP_ASPECT_NAME,
                    NATIVE_GROUP_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createEntityBatchResponse(
                userUrnWithoutPermissions, GROUP_MEMBERSHIP_ASPECT_NAME, groupMembership));

    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createRoleMembershipBatchResponse(
                groupWithAdminPermission, UrnUtils.getUrn("urn:li:dataHubRole:Admin")));

    clearInvocations(_entityClient);

    AuthorizationRequest request =
        new AuthorizationRequest(
            userUrnWithoutPermissions.toString(),
            "EDIT_USER_PROFILE",
            Optional.of(resourceSpec),
            Collections.emptyList(),
            null,
            List.of(groupWithAdminPermission),
            Collections.emptySet());

    assertEquals(_dataHubAuthorizer.authorize(request).getType(), AuthorizationResult.Type.ALLOW);

    verify(_entityClient, never())
        .batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(userUrnWithoutPermissions)),
            any());
    verify(_entityClient, times(1))
        .batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME)));
  }

  @Test
  public void testMultipleAuthorizeCallsReuseSessionActorRoleResolution() throws Exception {
    final EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:custom");
    final EntitySpec otherResourceSpec = new EntitySpec("dataset", "urn:li:dataset:other");

    final Urn userUrnWithoutPermissions = UrnUtils.getUrn("urn:li:corpuser:userWithoutRole");
    final Urn groupWithAdminPermission = UrnUtils.getUrn("urn:li:corpGroup:groupWithRole");
    final SessionActorIdentity sessionIdentity =
        new SessionActorIdentity(
            userUrnWithoutPermissions, List.of(groupWithAdminPermission), Set.of());

    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createRoleMembershipBatchResponse(
                groupWithAdminPermission, UrnUtils.getUrn("urn:li:dataHubRole:Admin")));

    clearInvocations(_entityClient);

    AuthorizationRequest requestOne =
        new AuthorizationRequest(
            userUrnWithoutPermissions.toString(),
            "EDIT_USER_PROFILE",
            Optional.of(resourceSpec),
            Collections.emptyList(),
            null,
            List.of(groupWithAdminPermission),
            Collections.emptySet(),
            sessionIdentity);
    AuthorizationRequest requestTwo =
        new AuthorizationRequest(
            userUrnWithoutPermissions.toString(),
            "EDIT_USER_PROFILE",
            Optional.of(otherResourceSpec),
            Collections.emptyList(),
            null,
            List.of(groupWithAdminPermission),
            Collections.emptySet(),
            sessionIdentity);

    assertEquals(
        _dataHubAuthorizer.authorize(requestOne, null, systemOpContext).getType(),
        AuthorizationResult.Type.ALLOW);
    assertEquals(
        _dataHubAuthorizer.authorize(requestTwo, null, systemOpContext).getType(),
        AuthorizationResult.Type.ALLOW);

    verify(_entityClient, times(1))
        .batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME)));
  }

  @Test
  public void testGetActorPoliciesWithSeededGroupsSkipsUserFetch() throws Exception {
    final Urn userUrnWithoutPermissions = UrnUtils.getUrn("urn:li:corpuser:userWithoutRole");
    final Urn groupWithAdminPermission = UrnUtils.getUrn("urn:li:corpGroup:groupWithRole");

    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createRoleMembershipBatchResponse(
                groupWithAdminPermission, UrnUtils.getUrn("urn:li:dataHubRole:Admin")));

    clearInvocations(_entityClient);

    Set<DataHubPolicyInfo> policies =
        _dataHubAuthorizer.getActorPolicies(
            userUrnWithoutPermissions, List.of(groupWithAdminPermission), Collections.emptySet());

    assertTrue(
        policies.stream().anyMatch(policy -> policy.getPrivileges().contains("EDIT_USER_PROFILE")));

    verify(_entityClient, never())
        .batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(userUrnWithoutPermissions)),
            any());
    verify(_entityClient, times(1))
        .batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME)));
  }

  @Test
  public void testGetGrantedPrivilegesSeedsSessionActorGroups() throws Exception {
    final Urn userUrnWithoutPermissions = UrnUtils.getUrn("urn:li:corpuser:userWithoutRole");
    final Urn groupWithAdminPermission = UrnUtils.getUrn("urn:li:corpGroup:groupWithRole");

    when(_entityClient.batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(groupWithAdminPermission)),
            eq(Collections.singleton(ROLE_MEMBERSHIP_ASPECT_NAME))))
        .thenReturn(
            createRoleMembershipBatchResponse(
                groupWithAdminPermission, UrnUtils.getUrn("urn:li:dataHubRole:Admin")));

    OperationContext sessionOpContext = mock(OperationContext.class);
    ActorContext actorContext = mock(ActorContext.class);
    when(sessionOpContext.getSessionActorContext()).thenReturn(actorContext);
    when(actorContext.getActorUrn()).thenReturn(userUrnWithoutPermissions);
    when(actorContext.getGroupMembership()).thenReturn(List.of(groupWithAdminPermission));
    when(actorContext.getDirectRoleMembership()).thenReturn(Collections.emptySet());
    io.datahubproject.metadata.context.AuthorizationContext authorizationContext =
        mock(io.datahubproject.metadata.context.AuthorizationContext.class);
    when(sessionOpContext.getAuthorizationContext()).thenReturn(authorizationContext);
    when(authorizationContext.getSessionActorIdentity(userUrnWithoutPermissions)).thenReturn(null);

    clearInvocations(_entityClient);

    EntitySpec resourceSpec = new EntitySpec("dataset", "urn:li:dataset:test");
    PolicyEngine.PolicyGrantedPrivileges result =
        _dataHubAuthorizer.getGrantedPrivileges(
            userUrnWithoutPermissions.toString(), Optional.of(resourceSpec), sessionOpContext);

    assertTrue(result.getPrivileges().contains("EDIT_USER_PROFILE"));

    verify(_entityClient, never())
        .batchGetV2(
            any(OperationContext.class),
            any(),
            eq(Collections.singleton(userUrnWithoutPermissions)),
            any());
  }

  @Test
  public void testGetActorGroupsUsesSessionContextCache() {
    final Urn userUrn = UrnUtils.getUrn("urn:li:corpuser:test");
    final Urn groupUrn = UrnUtils.getUrn("urn:li:corpGroup:testGroup");

    OperationContext sessionOpContext = mock(OperationContext.class);
    ActorContext actorContext = mock(ActorContext.class);
    when(sessionOpContext.getSessionActorContext()).thenReturn(actorContext);
    when(actorContext.getActorUrn()).thenReturn(userUrn);
    when(actorContext.getGroupMembership()).thenReturn(List.of(groupUrn));

    clearInvocations(_entityClient);

    Collection<Urn> groups = _dataHubAuthorizer.getActorGroups(userUrn, sessionOpContext);

    assertEquals(groups, List.of(groupUrn));
    verifyNoInteractions(_entityClient);
  }

  // An existing container with a stored platform instance and no domains gets its first domains.
  // The proposed domains must be evaluated alongside the stored instance, not instead of it.
  @Test
  public void testFirstDomainWriteKeepsStoredPlatformInstance_equalsPolicyAllows() {
    DataHubAuthorizer authorizer = authorizerWithStoredContainer(new AtomicInteger());
    seedFirstDomainsFromBatch(CHILD_DOMAIN_URN);

    assertEquals(
        authorizeEditOnContainer(
            authorizer,
            containerEditPolicy(
                "DATA_PLATFORM_INSTANCE", PolicyMatchCondition.EQUALS, STORED_INSTANCE)),
        AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testFirstDomainWriteKeepsStoredPlatformInstance_notEqualsPolicyDenies() {
    DataHubAuthorizer authorizer = authorizerWithStoredContainer(new AtomicInteger());
    seedFirstDomainsFromBatch(CHILD_DOMAIN_URN);

    assertEquals(
        authorizeEditOnContainer(
            authorizer,
            containerEditPolicy(
                "DATA_PLATFORM_INSTANCE", PolicyMatchCondition.NOT_EQUALS, STORED_INSTANCE)),
        AuthorizationResult.Type.DENY);
  }

  @Test
  public void testFirstDomainWriteStillMatchesProposedDomain() {
    AtomicInteger storedDomainReads = new AtomicInteger();
    DataHubAuthorizer authorizer = authorizerWithStoredContainer(storedDomainReads);
    seedFirstDomainsFromBatch(CHILD_DOMAIN_URN);

    assertEquals(
        authorizeEditOnContainer(
            authorizer,
            containerEditPolicy(
                "DOMAIN", PolicyMatchCondition.EQUALS, CHILD_DOMAIN_URN.toString())),
        AuthorizationResult.Type.ALLOW);
    // The proposed domains replace the stored domain resolver; it must never be invoked.
    assertEquals(storedDomainReads.get(), 0);
  }

  @Test
  public void testFirstDomainOverrideAppliesToSpecCachedBeforeSeeding() {
    DataHubAuthorizer authorizer = authorizerWithStoredContainer(new AtomicInteger());
    DataHubPolicyInfo domainPolicy =
        containerEditPolicy("DOMAIN", PolicyMatchCondition.EQUALS, CHILD_DOMAIN_URN.toString());
    // Populates the request cache with the stored (domain-less) spec.
    assertEquals(authorizeEditOnContainer(authorizer, domainPolicy), AuthorizationResult.Type.DENY);

    seedFirstDomainsFromBatch(CHILD_DOMAIN_URN);

    assertEquals(
        authorizeEditOnContainer(authorizer, domainPolicy), AuthorizationResult.Type.ALLOW);
  }

  // Same as above, but through the request's authorization result cache: a result cached before
  // the proposed domains were seeded must not answer the check made after seeding.
  @Test
  public void testFirstDomainOverrideAppliesToResultCachedBeforeSeeding() {
    DataHubAuthorizer authorizer = authorizerWithStoredContainer(new AtomicInteger());
    io.datahubproject.metadata.context.AuthorizationContext authorizationContext =
        io.datahubproject.metadata.context.AuthorizationContext.builder()
            .authorizer(authorizer)
            .build();
    OperationContext sessionOpContext = mock(OperationContext.class);
    when(sessionOpContext.getAuthorizationContext()).thenReturn(authorizationContext);
    ActorContext actorContext =
        ActorContext.builder()
            .authentication(
                new Authentication(new Actor(ActorType.USER, INSTANCE_SCOPED_USER.getId()), ""))
            .actorPoliciesByPrivilege(
                Map.of(
                    "EDIT_ENTITY",
                    List.of(
                        containerEditPolicy(
                            "DOMAIN", PolicyMatchCondition.EQUALS, CHILD_DOMAIN_URN.toString()))))
            .build();
    EntitySpec container = new EntitySpec(CONTAINER_ENTITY_NAME, EXISTING_CONTAINER_URN.toString());

    assertEquals(
        authorizationContext
            .authorize(sessionOpContext, actorContext, "EDIT_ENTITY", container)
            .getType(),
        AuthorizationResult.Type.DENY);

    DomainWriteAuthorizationUtils.seedProposedDomainResourceSpec(
        sessionOpContext, container, Set.of(CHILD_DOMAIN_URN.toString()));

    assertEquals(
        authorizationContext
            .authorize(sessionOpContext, actorContext, "EDIT_ENTITY", container)
            .getType(),
        AuthorizationResult.Type.ALLOW);
  }

  @Test
  public void testFieldOverridesIgnoredForForeignCache() {
    DataHubAuthorizer authorizer = authorizerWithStoredContainer(new AtomicInteger());
    seedFirstDomainsFromBatch(CHILD_DOMAIN_URN);

    // A cache that is not the seeded context's own cache must not pick up its overrides.
    AuthorizationRequest request =
        editOnContainerRequest(
            containerEditPolicy(
                "DOMAIN", PolicyMatchCondition.EQUALS, CHILD_DOMAIN_URN.toString()));
    assertEquals(
        authorizer.authorize(request, new HashMap<>()).getType(), AuthorizationResult.Type.DENY);
  }

  private DataHubPolicyInfo createDataHubPolicyInfo(
      boolean active, List<String> privileges, @Nullable final Urn domain) throws Exception {

    List<Urn> users =
        ImmutableList.of(
            Urn.createFromString("urn:li:corpuser:user1"),
            Urn.createFromString("urn:li:corpuser:user2"));
    List<Urn> groups =
        ImmutableList.of(
            Urn.createFromString("urn:li:corpGroup:group1"),
            Urn.createFromString("urn:li:corpGroup:group2"));

    final DataHubActorFilter actorFilter = new DataHubActorFilter();
    actorFilter.setResourceOwners(true);
    actorFilter.setAllUsers(true);
    actorFilter.setAllGroups(true);
    actorFilter.setUsers(new UrnArray(users));
    actorFilter.setGroups(new UrnArray(groups));

    return createDataHubPolicyInfoFor(active, privileges, domain, null, actorFilter);
  }

  private DataHubPolicyInfo createDataHubPolicyInfoFor(
      boolean active,
      List<String> privileges,
      @Nullable final Urn domain,
      @Nullable final Urn container,
      Urn user)
      throws Exception {
    DataHubActorFilter actorFilter = new DataHubActorFilter().setUsers(new UrnArray(List.of(user)));
    return createDataHubPolicyInfoFor(active, privileges, domain, container, actorFilter);
  }

  private DataHubPolicyInfo createDataHubPolicyInfoFor(
      boolean active,
      List<String> privileges,
      @Nullable final Urn domain,
      @Nullable final Urn container,
      DataHubActorFilter actorFilter)
      throws Exception {
    final DataHubPolicyInfo dataHubPolicyInfo = new DataHubPolicyInfo();
    dataHubPolicyInfo.setType(METADATA_POLICY_TYPE);
    dataHubPolicyInfo.setState(active ? ACTIVE_POLICY_STATE : INACTIVE_POLICY_STATE);
    dataHubPolicyInfo.setPrivileges(new StringArray(privileges));
    dataHubPolicyInfo.setDisplayName("My Test Display");
    dataHubPolicyInfo.setDescription("My test display!");
    dataHubPolicyInfo.setEditable(true);
    dataHubPolicyInfo.setActors(actorFilter);

    final DataHubResourceFilter resourceFilter = new DataHubResourceFilter();
    resourceFilter.setType("dataset");

    Map<EntityFieldType, List<String>> filterParams = new HashMap<>();

    if (domain == null && container == null) {
      resourceFilter.setAllResources(true);
    }

    if (domain != null) {
      filterParams.put(EntityFieldType.DOMAIN, Collections.singletonList(domain.toString()));
    }

    if (container != null) {
      filterParams.put(EntityFieldType.CONTAINER, Collections.singletonList(container.toString()));
    }
    resourceFilter.setFilter(FilterUtils.newFilter(filterParams));
    dataHubPolicyInfo.setResources(resourceFilter);

    return dataHubPolicyInfo;
  }

  private Ownership createOwnershipAspect(final List<Urn> userOwners, final List<Urn> groupOwners)
      throws Exception {
    final Ownership ownershipAspect = new Ownership();
    final OwnerArray owners = new OwnerArray();

    if (userOwners != null) {
      userOwners.forEach(
          userUrn -> {
            final Owner userOwner = new Owner();
            userOwner.setOwner(userUrn);
            userOwner.setType(OwnershipType.DATAOWNER);
            owners.add(userOwner);
          });
    }

    if (groupOwners != null) {
      groupOwners.forEach(
          groupUrn -> {
            final Owner groupOwner = new Owner();
            groupOwner.setOwner(groupUrn);
            groupOwner.setType(OwnershipType.DATAOWNER);
            owners.add(groupOwner);
          });
    }

    ownershipAspect.setOwners(owners);
    ownershipAspect.setLastModified(
        new AuditStamp().setTime(0).setActor(Urn.createFromString("urn:li:corpuser:foo")));
    return ownershipAspect;
  }

  private EntityResponse createDomainsResponse(final Urn domainUrn) {
    final List<Urn> domainUrns = ImmutableList.of(domainUrn);
    final EntityResponse domainsResponse = new EntityResponse();
    EnvelopedAspectMap domainsAspectMap = new EnvelopedAspectMap();
    final Domains domains = new Domains();
    domains.setDomains(new UrnArray(domainUrns));
    domainsAspectMap.put(
        DOMAINS_ASPECT_NAME,
        new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(domains.data())));
    domainsResponse.setAspects(domainsAspectMap);
    return domainsResponse;
  }

  private EntityResponse createContainerResponse(final Urn containerUrn) {
    final EntityResponse response = new EntityResponse();
    EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
    Container container = new Container().setContainer(containerUrn);
    aspectMap.put(
        CONTAINER_ASPECT_NAME,
        new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(container.data())));
    response.setAspects(aspectMap);
    return response;
  }

  private Map<Urn, EntityResponse> createDomainPropertiesBatchResponse(
      @Nullable final Urn parentDomainUrn) {
    final Map<Urn, EntityResponse> batchResponse = new HashMap<>();
    final EntityResponse response = new EntityResponse();
    EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
    final DomainProperties properties = new DomainProperties();
    if (parentDomainUrn != null) {
      properties.setParentDomain(parentDomainUrn);
    }
    aspectMap.put(
        DOMAIN_PROPERTIES_ASPECT_NAME,
        new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(properties.data())));
    response.setAspects(aspectMap);
    batchResponse.put(parentDomainUrn, response);
    return batchResponse;
  }

  private Map<Urn, EntityResponse> createRoleMembershipBatchResponse(
      final Urn actorUrn, @Nullable final Urn roleUrn) {
    final RoleMembership membership = new RoleMembership();
    if (roleUrn != null) {
      membership.setRoles(new UrnArray(roleUrn));
    }
    return createEntityBatchResponse(actorUrn, ROLE_MEMBERSHIP_ASPECT_NAME, membership);
  }

  private Map<Urn, EntityResponse> createEntityBatchResponse(
      final Urn actorUrn, final String aspectName, final RecordTemplate aspect) {
    final Map<Urn, EntityResponse> batchResponse = new HashMap<>();
    final EntityResponse response = new EntityResponse();
    EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
    aspectMap.put(
        aspectName, new EnvelopedAspect().setValue(new com.linkedin.entity.Aspect(aspect.data())));
    response.setAspects(aspectMap);
    batchResponse.put(actorUrn, response);
    return batchResponse;
  }

  private RetrieverContext createRetrieverContextWithDomainHierarchy() {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getLatestAspectObjects(
            any(OperationContext.class),
            anySet(),
            eq(Collections.singleton(DOMAIN_PROPERTIES_ASPECT_NAME))))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Set<Urn> urns = invocation.getArgument(1);
              Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              for (Urn urn : urns) {
                DomainProperties properties = new DomainProperties();
                if (CHILD_DOMAIN_URN.equals(urn)) {
                  properties.setParentDomain(PARENT_DOMAIN_URN);
                }
                result.put(
                    urn, Map.of(DOMAIN_PROPERTIES_ASPECT_NAME, new Aspect(properties.data())));
              }
              return result;
            });

    when(aspectRetriever.getLatestAspectObjects(
            any(OperationContext.class),
            anySet(),
            eq(Collections.singleton(CONTAINER_ASPECT_NAME))))
        .thenAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              Set<Urn> urns = invocation.getArgument(1);
              Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              for (Urn urn : urns) {
                Container container = new Container();
                if (CHILD_CONTAINER_URN.equals(urn)) {
                  container.setContainer(PARENT_CONTAINER_URN);
                }
                result.put(urn, Map.of(CONTAINER_ASPECT_NAME, new Aspect(container.data())));
              }
              return result;
            });

    return RetrieverContext.builder()
        .graphRetriever(GraphRetriever.EMPTY)
        .searchRetriever(SearchRetriever.EMPTY)
        .cachingAspectRetriever(CachingAspectRetriever.EMPTY)
        .aspectRetriever(aspectRetriever)
        .entityGraphCache(EntityGraphCache.NO_OP)
        .build();
  }

  private EntitySpec selfEntitySpec() {
    return new EntitySpec(CORP_USER_ENTITY_NAME, SELF_USER.toString());
  }

  private AuthorizerContext createAuthorizerContext(
      final OperationContext systemOpContext, final SystemEntityClient entityClient) {
    return new AuthorizerContext(
        Collections.emptyMap(),
        new DefaultEntitySpecResolver(systemOpContext, entityClient, _groupService));
  }

  /**
   * Authorizer whose resolver serves fixed stored fields for {@link #EXISTING_CONTAINER_URN}: a
   * platform instance and an empty domain. Counts stored-domain reads so tests can prove an
   * overridden resolver stays lazy.
   */
  private DataHubAuthorizer authorizerWithStoredContainer(final AtomicInteger storedDomainReads) {
    DataHubAuthorizer authorizer =
        new DataHubAuthorizer(
            systemOpContext,
            _entityClient,
            _groupService,
            0,
            0,
            DataHubAuthorizer.AuthorizationMode.DEFAULT,
            1);
    authorizer.init(
        Collections.emptyMap(),
        new AuthorizerContext(
            Collections.emptyMap(),
            spec -> {
              Map<EntityFieldType, FieldResolver> resolvers = new EnumMap<>(EntityFieldType.class);
              resolvers.put(
                  EntityFieldType.TYPE,
                  FieldResolver.getResolverFromValues(Set.of(spec.getType())));
              resolvers.put(
                  EntityFieldType.URN,
                  FieldResolver.getResolverFromValues(Set.of(spec.getEntity())));
              if (EXISTING_CONTAINER_URN.toString().equals(spec.getEntity())) {
                resolvers.put(
                    EntityFieldType.DATA_PLATFORM_INSTANCE,
                    FieldResolver.getResolverFromValues(Set.of(STORED_INSTANCE)));
                resolvers.put(
                    EntityFieldType.DOMAIN,
                    new FieldResolver(
                        () -> {
                          storedDomainReads.incrementAndGet();
                          return CompletableFuture.completedFuture(FieldResolver.emptyFieldValue());
                        }));
              }
              return new ResolvedEntitySpec(spec, resolvers);
            }));
    return authorizer;
  }

  /**
   * Seeds a {@code domains} UPSERT for {@link #EXISTING_CONTAINER_URN} the way the ingest API does:
   * the entity exists and has no stored {@code domains} aspect, so the proposed domains are used.
   */
  private void seedFirstDomainsFromBatch(final Urn domainUrn) {
    AspectRetriever batchRetriever = mock(AspectRetriever.class);
    when(batchRetriever.entityExists(any(), anySet()))
        .thenReturn(Map.of(EXISTING_CONTAINER_URN, true));
    // getLatestAspectObjects stays unstubbed: Mockito returns an empty map (no domains aspect).

    BatchItem domainsUpsert = mock(BatchItem.class);
    when(domainsUpsert.getUrn()).thenReturn(EXISTING_CONTAINER_URN);
    when(domainsUpsert.getAspectName()).thenReturn(DOMAINS_ASPECT_NAME);
    when(domainsUpsert.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(domainsUpsert.getAspect(Domains.class))
        .thenReturn(new Domains().setDomains(new UrnArray(List.of(domainUrn))));

    DomainWriteAuthorizationUtils.seedProposedDomainsForApiAuth(
        systemOpContext, systemOpContext, batchRetriever, List.of(domainsUpsert));
  }

  private AuthorizationRequest ownerPolicyRequest(final String privilege) throws Exception {
    final DataHubPolicyInfo ownerPolicy =
        createDataHubPolicyInfoFor(
            true, List.of(privilege), null, null, new DataHubActorFilter().setResourceOwners(true));
    return new AuthorizationRequest(
        RESOURCE_OWNER.toString(),
        privilege,
        Optional.of(new EntitySpec("dataset", OWNED_RESOURCE.toString())),
        Collections.emptyList(),
        Map.of(privilege, List.<RecordTemplate>of(ownerPolicy)));
  }

  private AuthorizationRequest editOnContainerRequest(final DataHubPolicyInfo policy) {
    return new AuthorizationRequest(
        INSTANCE_SCOPED_USER.toString(),
        "EDIT_ENTITY",
        Optional.of(new EntitySpec(CONTAINER_ENTITY_NAME, EXISTING_CONTAINER_URN.toString())),
        Collections.emptyList(),
        Map.of("EDIT_ENTITY", List.<RecordTemplate>of(policy)));
  }

  private AuthorizationResult.Type authorizeEditOnContainer(
      final DataHubAuthorizer authorizer, final DataHubPolicyInfo policy) {
    return authorizer
        .authorize(
            editOnContainerRequest(policy),
            systemOpContext.getAuthorizationContext().getSessionResourceSpecCache(),
            systemOpContext)
        .getType();
  }

  private static DataHubPolicyInfo containerEditPolicy(
      final String field, final PolicyMatchCondition condition, final String value) {
    return new DataHubPolicyInfo()
        .setDisplayName("Edit containers by " + field + " " + condition)
        .setDescription("Container edit scoped by " + field)
        .setType(METADATA_POLICY_TYPE)
        .setState(ACTIVE_POLICY_STATE)
        .setEditable(true)
        .setPrivileges(new StringArray(List.of("EDIT_ENTITY")))
        .setActors(new DataHubActorFilter().setUsers(new UrnArray(List.of(INSTANCE_SCOPED_USER))))
        .setResources(
            new DataHubResourceFilter()
                .setFilter(
                    new PolicyMatchFilter()
                        .setCriteria(
                            new PolicyMatchCriterionArray(
                                List.of(
                                    new PolicyMatchCriterion()
                                        .setField("TYPE")
                                        .setCondition(PolicyMatchCondition.EQUALS)
                                        .setValues(new StringArray(List.of(CONTAINER_ENTITY_NAME))),
                                    new PolicyMatchCriterion()
                                        .setField(field)
                                        .setCondition(condition)
                                        .setValues(new StringArray(List.of(value))))))));
  }
}
