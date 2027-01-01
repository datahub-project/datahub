package com.linkedin.metadata.authorization;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.authorization.EntityFieldType;
import com.datahub.authorization.FieldResolver;
import com.datahub.authorization.ResolvedEntitySpec;
import com.datahub.context.OperationFingerprint;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.domain.DomainAssociation;
import com.linkedin.domain.DomainAssociationArray;
import com.linkedin.domain.Domains;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.aspect.patch.template.Template;
import com.linkedin.metadata.aspect.patch.template.common.DomainsTemplate;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.SnapshotEntityRegistry;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

public class DomainWriteAuthorizationUtilsTest {

  private static final Urn DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)");
  private static final Urn CHART_URN = UrnUtils.getUrn("urn:li:chart:(looker,chart.1)");
  private static final Urn DATA_PRODUCT_URN = UrnUtils.getUrn("urn:li:dataProduct:auth-test");
  private static final Urn DOMAIN_X = UrnUtils.getUrn("urn:li:domain:engineering");
  private static final Urn DOMAIN_Y = UrnUtils.getUrn("urn:li:domain:marketing");
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final AuditStamp AUDIT_STAMP =
      new AuditStamp().setActor(UrnUtils.getUrn("urn:li:corpuser:datahub")).setTime(0L);

  @Test
  public void testShouldUseProposedDomains_newEntityWithDomains() {
    assertTrue(DomainWriteAuthorizationUtils.shouldUseProposedDomainsForMatch(false, false, true));
  }

  @Test
  public void testShouldUseProposedDomains_newEntityWithoutDomains() {
    assertFalse(
        DomainWriteAuthorizationUtils.shouldUseProposedDomainsForMatch(false, false, false));
  }

  @Test
  public void testShouldUseProposedDomains_existingEntityMissingDomains() {
    assertTrue(DomainWriteAuthorizationUtils.shouldUseProposedDomainsForMatch(true, false, true));
  }

  @Test
  public void testExistingDomainsOnlyDropsMissingDomains() {
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.entityExists(any(), eq(Set.of(DOMAIN_X, DOMAIN_Y))))
        .thenReturn(Map.of(DOMAIN_X, false, DOMAIN_Y, true));
    Domains before = new Domains().setDomains(new UrnArray(DOMAIN_X, DOMAIN_Y));

    Domains pruned =
        DomainWriteAuthorizationUtils.existingDomainsOnly(
            OperationFingerprint.EMPTY, retriever, before);

    assertTrue(DomainWriteAuthorizationUtils.hasDomainMembership(pruned));
    assertEquals(pruned.getDomains().size(), 1);
    assertEquals(pruned.getDomains().get(0), DOMAIN_Y);
  }

  @Test
  public void testExistingDomainsOnlyAllMissingYieldsEmptyMembership() {
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.entityExists(any(), eq(Set.of(DOMAIN_X)))).thenReturn(Map.of(DOMAIN_X, false));
    Domains before = new Domains().setDomains(new UrnArray(DOMAIN_X));

    Domains pruned =
        DomainWriteAuthorizationUtils.existingDomainsOnly(
            OperationFingerprint.EMPTY, retriever, before);

    assertFalse(DomainWriteAuthorizationUtils.hasDomainMembership(pruned));
  }

  @Test
  public void testResolveApiOperation_upsertNewEntityUsesCreate() {
    assertEquals(
        DomainWriteAuthorizationUtils.resolveApiOperation(ChangeType.UPSERT, false),
        ApiOperation.CREATE);
  }

  @Test
  public void testResolveApiOperation_upsertExistingUsesUpdate() {
    assertEquals(
        DomainWriteAuthorizationUtils.resolveApiOperation(ChangeType.UPSERT, true),
        ApiOperation.UPDATE);
  }

  @Test
  public void testResolveApiOperation_createEntityOnExistingUsesUpdate() {
    assertEquals(
        DomainWriteAuthorizationUtils.resolveApiOperation(ChangeType.CREATE_ENTITY, true),
        ApiOperation.UPDATE);
  }

  @Test
  public void testResolveApiOperation_aspectCreateAlwaysUpdate() {
    assertEquals(
        DomainWriteAuthorizationUtils.resolveApiOperation(ChangeType.CREATE, false),
        ApiOperation.UPDATE);
  }

  @Test
  public void testResolveApiOperation_patchMissingEntityUsesCreate() {
    assertEquals(
        DomainWriteAuthorizationUtils.resolveApiOperation(ChangeType.PATCH, false),
        ApiOperation.CREATE);
  }

  @Test
  public void testResolveApiOperation_patchExistingUsesUpdate() {
    assertEquals(
        DomainWriteAuthorizationUtils.resolveApiOperation(ChangeType.PATCH, true),
        ApiOperation.UPDATE);
  }

  @Test
  public void testHasDomainMembership() {
    assertFalse(DomainWriteAuthorizationUtils.hasDomainMembership(null));
    assertFalse(DomainWriteAuthorizationUtils.hasDomainMembership(new Domains()));
    assertTrue(
        DomainWriteAuthorizationUtils.hasDomainMembership(
            new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)))));
  }

  @Test
  public void testIsAuthorizedDomainsEdit_nullAfterWithBeforeDenies() {
    AuthorizationSession session = mock(AuthorizationSession.class);
    Domains before = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(session, DATASET_URN, before, null));
  }

  @Test
  public void testLookupDomainsAspectPrivileges_updateIncludesEditDomain() {
    Disjunctive<Conjunctive<PoliciesConfig.Privilege>> privileges =
        DomainWriteAuthorizationUtils.lookupDomainsAspectPrivileges(ApiOperation.UPDATE, "dataset");
    assertTrue(containsPrivilege(privileges, PoliciesConfig.EDIT_ENTITY_PRIVILEGE));
    assertTrue(containsPrivilege(privileges, PoliciesConfig.EDIT_ENTITY_DOMAINS_PRIVILEGE));
  }

  @Test
  public void testLookupDomainsAspectPrivileges_createOmitsEditDomain() {
    Disjunctive<Conjunctive<PoliciesConfig.Privilege>> privileges =
        DomainWriteAuthorizationUtils.lookupDomainsAspectPrivileges(ApiOperation.CREATE, "dataset");
    assertFalse(containsPrivilege(privileges, PoliciesConfig.EDIT_ENTITY_DOMAINS_PRIVILEGE));
    assertTrue(containsPrivilege(privileges, PoliciesConfig.EDIT_ENTITY_PRIVILEGE));
  }

  @Test
  public void testIsAuthorizedEntityWrite_updateAllowsEditDomainAlone() {
    AuthorizationSession session =
        sessionAllowing(PoliciesConfig.EDIT_ENTITY_DOMAINS_PRIVILEGE.getType());
    Domains proposed = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedEntityWrite(
            session, DATASET_URN, ApiOperation.UPDATE, true, proposed));
  }

  @Test
  public void testIsAuthorizedEntityWrite_createRejectsEditDomainAlone() {
    AuthorizationSession session =
        sessionAllowing(PoliciesConfig.EDIT_ENTITY_DOMAINS_PRIVILEGE.getType());
    Domains proposed = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedEntityWrite(
            session, DATASET_URN, ApiOperation.CREATE, true, proposed));
  }

  @Test
  public void testIsAuthorizedDataProductDomainsEstablish_needsManageOnEveryProposedDomain() {
    AuthorizationSession session = dataProductManagerSession(Set.of(DOMAIN_X));
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsEstablish(
            session, DATA_PRODUCT_URN, domains(DOMAIN_X)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsEstablish(
            session, DATA_PRODUCT_URN, domains(DOMAIN_Y)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsEstablish(
            session,
            DATA_PRODUCT_URN,
            new Domains().setDomains(new UrnArray(List.of(DOMAIN_X, DOMAIN_Y)))));
    // Nothing to establish, another entity type, or a proposed URN that is not a domain.
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsEstablish(
            session, DATA_PRODUCT_URN, new Domains()));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsEstablish(
            session, DATASET_URN, domains(DOMAIN_X)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsEstablish(
            dataProductManagerSession(Set.of(DATASET_URN)),
            DATA_PRODUCT_URN,
            domains(DATASET_URN)));
    // The generic entity write stays entity-agnostic: no data product shortcut in it.
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedEntityWrite(
            session, DATA_PRODUCT_URN, ApiOperation.CREATE, true, domains(DOMAIN_X)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedEntityWrite(
            session, DATA_PRODUCT_URN, ApiOperation.UPDATE, true, domains(DOMAIN_X)));
  }

  @Test
  public void testIsAuthorizedDataProductDomainsEstablish_ignoresManageAllDataProducts() {
    // MANAGE_ALL_DATA_PRODUCTS is covered by isAuthorizedDataProductDomainsWithManageAll, which the
    // validator checks first.
    AuthorizationSession session =
        sessionAllowing(PoliciesConfig.MANAGE_ALL_DATA_PRODUCTS_PRIVILEGE.getType());
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsEstablish(
            session, DATA_PRODUCT_URN, domains(DOMAIN_X)));
  }

  @Test
  public void testIsAuthorizedDataProductDomainsWithManageAll() {
    AuthorizationSession session =
        sessionAllowing(PoliciesConfig.MANAGE_ALL_DATA_PRODUCTS_PRIVILEGE.getType());
    // Set, change or clear: any set of domain URNs, including none.
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsWithManageAll(
            session, DATA_PRODUCT_URN, domains(DOMAIN_Y)));
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsWithManageAll(
            session, DATA_PRODUCT_URN, new Domains()));
    // An unresolved proposal, a non-domain URN, or another entity type is not covered.
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsWithManageAll(
            session, DATA_PRODUCT_URN, null));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsWithManageAll(
            session, DATA_PRODUCT_URN, domains(DATASET_URN)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsWithManageAll(
            session, DATASET_URN, domains(DOMAIN_X)));
    // Without the privilege.
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDataProductDomainsWithManageAll(
            dataProductManagerSession(Set.of(DOMAIN_X)), DATA_PRODUCT_URN, domains(DOMAIN_X)));
  }

  @Test
  public void testIsAuthorizedDomainsEdit_dataProductFirstDomainsAllowedForDomainManager() {
    AuthorizationSession session = dataProductManagerSession(Set.of(DOMAIN_X));
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATA_PRODUCT_URN, null, domains(DOMAIN_X)));
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATA_PRODUCT_URN, new Domains(), domains(DOMAIN_X)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATA_PRODUCT_URN, null, domains(DOMAIN_Y)));
  }

  @Test
  public void testIsAuthorizedDomainsEdit_dataProductMoveIsNotAuthorizedByManageDataProducts() {
    // Moving or clearing a placed product is an edit of that product, even for a manager of both
    // domains; the GraphQL setDomain mutation requires the same.
    AuthorizationSession session = dataProductManagerSession(Set.of(DOMAIN_X, DOMAIN_Y));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATA_PRODUCT_URN, domains(DOMAIN_X), domains(DOMAIN_Y)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATA_PRODUCT_URN, domains(DOMAIN_X), new Domains()));
  }

  @Test
  public void testIsAuthorizedDomainsEdit_associationOnlyBeforeDomainsAreEvaluated() {
    Domains associationBacked =
        new Domains()
            .setDomainAssociations(
                new DomainAssociationArray(List.of(new DomainAssociation().setDomain(DOMAIN_X))));
    assertTrue(DomainWriteAuthorizationUtils.hasDomainMembership(associationBacked));
    // A writer allowed only in the proposed domain must not move an entity out of its current
    // one, whether the current domain is listed in domains or only in domainAssociations.
    OperationContext proposedDomainWriter = domainScopedWriterSession(DOMAIN_Y);
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            proposedDomainWriter, DATASET_URN, null, domains(DOMAIN_Y)));
    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            proposedDomainWriter, DATASET_URN, associationBacked, domains(DOMAIN_Y)));
  }

  @Test
  public void testIsAuthorizedDomainsEdit_clearAllowedWithEditDomain() {
    AuthorizationSession session =
        sessionAllowing(PoliciesConfig.EDIT_ENTITY_DOMAINS_PRIVILEGE.getType());
    Domains before = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    assertTrue(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATASET_URN, before, new Domains().setDomains(new UrnArray())));
  }

  @Test
  public void testExtractProposedDomainsByUrn() {
    Domains domains = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    AspectSpec domainsSpec = mock(AspectSpec.class);
    when(domainsSpec.getName()).thenReturn("domains");
    EntitySpec entitySpec = mock(EntitySpec.class);
    when(entitySpec.getName()).thenReturn("dataset");

    TestMCP item =
        TestMCP.builder()
            .urn(DATASET_URN)
            .entitySpec(entitySpec)
            .aspectSpec(domainsSpec)
            .recordTemplate(domains)
            .changeType(ChangeType.CREATE_ENTITY)
            .build();

    Map<Urn, Domains> proposed =
        DomainWriteAuthorizationUtils.extractProposedDomainsByUrn(List.of(item));
    assertEquals(proposed.size(), 1);
    assertEquals(
        EntityAspectAuthorizationUtils.resolveUniqueDomainUrns(proposed.get(DATASET_URN)),
        Set.of(DOMAIN_X));
  }

  @Test
  public void testExtractProposedDomainsFromItem_perItem() {
    Domains domainsA = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    Domains domainsB = new Domains().setDomains(new UrnArray(List.of(DOMAIN_Y)));
    AspectSpec domainsSpec = mock(AspectSpec.class);
    when(domainsSpec.getName()).thenReturn("domains");
    EntitySpec entitySpec = mock(EntitySpec.class);
    when(entitySpec.getName()).thenReturn("dataset");

    TestMCP first =
        TestMCP.builder()
            .urn(DATASET_URN)
            .entitySpec(entitySpec)
            .aspectSpec(domainsSpec)
            .recordTemplate(domainsB)
            .changeType(ChangeType.UPSERT)
            .build();
    TestMCP second =
        TestMCP.builder()
            .urn(DATASET_URN)
            .entitySpec(entitySpec)
            .aspectSpec(domainsSpec)
            .recordTemplate(domainsA)
            .changeType(ChangeType.UPSERT)
            .build();

    assertEquals(
        EntityAspectAuthorizationUtils.resolveUniqueDomainUrns(
            DomainWriteAuthorizationUtils.extractProposedDomainsFromItem(first)),
        Set.of(DOMAIN_Y));
    assertEquals(
        EntityAspectAuthorizationUtils.resolveUniqueDomainUrns(
            DomainWriteAuthorizationUtils.extractProposedDomainsFromItem(second)),
        Set.of(DOMAIN_X));
  }

  @Test
  public void testResolveDomainsAspectExists_groupsByEntityType() {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    Domains chartDomains = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    when(aspectRetriever.getLatestAspectObjects(
            any(), eq(Set.of(DATASET_URN)), eq(Set.of("domains"))))
        .thenReturn(Map.of(DATASET_URN, Map.of()));
    when(aspectRetriever.getLatestAspectObjects(
            any(), eq(Set.of(CHART_URN)), eq(Set.of("domains"))))
        .thenReturn(Map.of(CHART_URN, Map.of("domains", new Aspect(chartDomains.data()))));

    Map<Urn, Boolean> result =
        DomainWriteAuthorizationUtils.resolveDomainsAspectExists(
            OperationFingerprint.EMPTY, aspectRetriever, List.of(DATASET_URN, CHART_URN));

    assertFalse(result.get(DATASET_URN));
    assertTrue(result.get(CHART_URN));
    verify(aspectRetriever, times(1))
        .getLatestAspectObjects(any(), eq(Set.of(DATASET_URN)), eq(Set.of("domains")));
    verify(aspectRetriever, times(1))
        .getLatestAspectObjects(any(), eq(Set.of(CHART_URN)), eq(Set.of("domains")));
  }

  @Test
  public void testExtractProposedDomainsFromItem_skipsPatchWithoutDeserializing() {
    BatchItem patchItem = mock(BatchItem.class);
    when(patchItem.getAspectName()).thenReturn("domains");
    when(patchItem.getChangeType()).thenReturn(ChangeType.PATCH);
    when(patchItem.getUrn()).thenReturn(DATASET_URN);
    when(patchItem.getAspect(Domains.class))
        .thenThrow(
            new IllegalArgumentException(
                "application/json-patch+json content type is not supported"));
    when(patchItem.getRecordTemplate())
        .thenThrow(
            new IllegalArgumentException(
                "application/json-patch+json content type is not supported"));

    assertNull(DomainWriteAuthorizationUtils.extractProposedDomainsFromItem(patchItem));
    verify(patchItem, never()).getAspect(Domains.class);
    verify(patchItem, never()).getRecordTemplate();
  }

  @Test
  public void testResolveProposedDomainsForItem_patchAppliesAgainstEmpty() throws Exception {
    EntityRegistry registry = domainsPatchEntityRegistry();
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);

    MCPItem proposed = domainsAddPatchItem(registry, DOMAIN_X);

    Domains resolved =
        DomainWriteAuthorizationUtils.resolveProposedDomainsForItem(
            proposed, aspectRetriever, null);
    assertEquals(
        EntityAspectAuthorizationUtils.resolveUniqueDomainUrns(resolved), Set.of(DOMAIN_X));
  }

  @Test
  public void testResolveProposedDomainsForItem_patchFailureReturnsNull() {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(SnapshotEntityRegistry.getInstance());

    MCPItem badPatch = mock(MCPItem.class);
    when(badPatch.getAspectName()).thenReturn("domains");
    when(badPatch.getChangeType()).thenReturn(ChangeType.PATCH);
    when(badPatch.getUrn()).thenReturn(DATASET_URN);
    when(badPatch.getMetadataChangeProposal())
        .thenThrow(new IllegalStateException("unresolvable patch"));

    assertNull(
        DomainWriteAuthorizationUtils.resolveProposedDomainsForItem(
            badPatch, aspectRetriever, null));
  }

  @Test
  public void testResolveProposedDomainsForItem_skipsNonDomainsPatch() {
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    MCPItem tagsPatch = mock(MCPItem.class);
    when(tagsPatch.getAspectName()).thenReturn("globalTags");
    when(tagsPatch.getChangeType()).thenReturn(ChangeType.PATCH);
    when(tagsPatch.getUrn()).thenReturn(DATASET_URN);

    assertNull(
        DomainWriteAuthorizationUtils.resolveProposedDomainsForItem(
            tagsPatch, aspectRetriever, null));
    verify(tagsPatch, never()).getMetadataChangeProposal();
  }

  @Test
  public void testResolveProposedDomainsForItem_patchAppliesOverPriorInBatchDomains()
      throws Exception {
    EntityRegistry registry = domainsPatchEntityRegistry();
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);

    Domains prior = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    MCPItem patchItem = domainsAddPatchItem(registry, DOMAIN_Y);

    Domains resolved =
        DomainWriteAuthorizationUtils.resolveProposedDomainsForItem(
            patchItem, aspectRetriever, new Aspect(prior.data()));
    assertEquals(
        EntityAspectAuthorizationUtils.resolveUniqueDomainUrns(resolved),
        Set.of(DOMAIN_X, DOMAIN_Y));
  }

  @Test
  public void testAccumulateProposedDomainsFromBatchItems_upsertThenPatchChains() throws Exception {
    EntityRegistry registry = domainsPatchEntityRegistry();
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);

    AspectSpec domainsSpec = mock(AspectSpec.class);
    when(domainsSpec.getName()).thenReturn("domains");
    EntitySpec entitySpec = mock(EntitySpec.class);
    when(entitySpec.getName()).thenReturn("dataset");
    Domains upsertDomains = new Domains().setDomains(new UrnArray(List.of(DOMAIN_X)));
    TestMCP upsert =
        TestMCP.builder()
            .urn(DATASET_URN)
            .entitySpec(entitySpec)
            .aspectSpec(domainsSpec)
            .recordTemplate(upsertDomains)
            .changeType(ChangeType.UPSERT)
            .build();
    MCPItem patchItem = domainsAddPatchItem(registry, DOMAIN_Y);

    Map<Urn, Domains> proposed =
        DomainWriteAuthorizationUtils.accumulateProposedDomainsFromBatchItems(
            aspectRetriever, List.of(upsert, patchItem));

    assertEquals(
        EntityAspectAuthorizationUtils.resolveUniqueDomainUrns(proposed.get(DATASET_URN)),
        Set.of(DOMAIN_X, DOMAIN_Y));
  }

  @Test
  public void testSeedProposedDomainResourceSpec_recordsDomainOverrideOnly() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    com.datahub.authorization.EntitySpec resourceSpec =
        new com.datahub.authorization.EntitySpec(
            DATASET_URN.getEntityType(), DATASET_URN.toString());

    Map<EntityFieldType, FieldResolver> existingResolvers = new EnumMap<>(EntityFieldType.class);
    existingResolvers.put(
        EntityFieldType.OWNER,
        FieldResolver.getResolverFromValues(Set.of("urn:li:corpuser:alice")));
    ResolvedEntitySpec existing = new ResolvedEntitySpec(resourceSpec, existingResolvers);
    opContext.getAuthorizationContext().getSessionResourceSpecCache().put(resourceSpec, existing);

    DomainWriteAuthorizationUtils.seedProposedDomainResourceSpec(
        opContext, resourceSpec, Set.of(DOMAIN_X.toString()));
    DomainWriteAuthorizationUtils.seedProposedDomainResourceSpec(
        opContext, resourceSpec, Set.of(DOMAIN_Y.toString()));

    // The cached resolution is left alone; the latest proposed domains live in the override map.
    assertSame(
        opContext.getAuthorizationContext().getSessionResourceSpecCache().get(resourceSpec),
        existing);
    Map<EntityFieldType, FieldResolver> overrides =
        opContext.getAuthorizationContext().getSessionResourceFieldOverrides().get(resourceSpec);
    assertEquals(overrides.keySet(), Set.of(EntityFieldType.DOMAIN));
    assertEquals(
        overrides.get(EntityFieldType.DOMAIN).getFieldValuesFuture().join().getValues(),
        Set.of(DOMAIN_Y.toString()));
  }

  @Test
  public void testSeedProposedDomainResourceSpec_keepsOtherFieldOverrides() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    com.datahub.authorization.EntitySpec resourceSpec =
        new com.datahub.authorization.EntitySpec(
            DATASET_URN.getEntityType(), DATASET_URN.toString());
    String instance = "urn:li:dataPlatformInstance:(urn:li:dataPlatform:mysql,inst)";
    opContext
        .getAuthorizationContext()
        .putSessionResourceFieldOverride(
            resourceSpec,
            EntityFieldType.DATA_PLATFORM_INSTANCE,
            FieldResolver.getResolverFromValues(Set.of(instance)));

    DomainWriteAuthorizationUtils.seedProposedDomainResourceSpec(
        opContext, resourceSpec, Set.of(DOMAIN_X.toString()));

    Map<EntityFieldType, FieldResolver> overrides =
        opContext.getAuthorizationContext().getSessionResourceFieldOverrides().get(resourceSpec);
    assertEquals(
        overrides.keySet(), Set.of(EntityFieldType.DOMAIN, EntityFieldType.DATA_PLATFORM_INSTANCE));
    assertEquals(
        overrides
            .get(EntityFieldType.DATA_PLATFORM_INSTANCE)
            .getFieldValuesFuture()
            .join()
            .getValues(),
        Set.of(instance));
  }

  @Test
  public void testIsAuthorizedDomainsEdit_moveDeniedAfterEntityCheckInSameRequest() {
    OperationContext session = domainXScopedWriterSession();
    // The URN-level ingest check runs first in the same request and allows the edit.
    assertEquals(
        session
            .authorize(
                "EDIT_ENTITY",
                new com.datahub.authorization.EntitySpec(
                    DATASET_URN.getEntityType(), DATASET_URN.toString()))
            .getType(),
        AuthorizationResult.Type.ALLOW);

    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATASET_URN, domains(DOMAIN_X), domains(DOMAIN_Y)));
  }

  @Test
  public void testIsAuthorizedDomainsEdit_moveDeniedWithoutRightsOnProposedDomain() {
    OperationContext session = domainXScopedWriterSession();

    assertFalse(
        DomainWriteAuthorizationUtils.isAuthorizedDomainsEdit(
            session, DATASET_URN, domains(DOMAIN_X), domains(DOMAIN_Y)));
  }

  /**
   * A real session for a writer allowed Edit Entity only on entities in {@link #DOMAIN_X}, so the
   * request-scoped authorization cache and domain overrides are exercised. The entity's stored
   * domain is {@link #DOMAIN_X}.
   */
  private static OperationContext domainXScopedWriterSession() {
    return domainScopedWriterSession(DOMAIN_X);
  }

  /** Like {@link #domainXScopedWriterSession()} for an arbitrary allowed (and stored) domain. */
  private static OperationContext domainScopedWriterSession(Urn allowedDomain) {
    AtomicReference<OperationContext> sessionRef = new AtomicReference<>();
    Authorizer domainScopedAuthorizer =
        new Authorizer() {
          @Override
          public AuthorizationResult authorize(AuthorizationRequest request) {
            Map<EntityFieldType, FieldResolver> overrides =
                sessionRef
                    .get()
                    .getAuthorizationContext()
                    .getSessionResourceFieldOverrides()
                    .get(request.getResourceSpec().orElseThrow());
            Set<String> domains =
                overrides == null
                    ? Set.of(allowedDomain.toString())
                    : overrides
                        .get(EntityFieldType.DOMAIN)
                        .getFieldValuesFuture()
                        .join()
                        .getValues();
            boolean allowed =
                "EDIT_ENTITY".equals(request.getPrivilege())
                    && domains.contains(allowedDomain.toString());
            return new AuthorizationResult(
                request,
                allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                null);
          }
        };
    OperationContext session =
        TestOperationContexts.userContextNoSearchAuthorization(
            domainScopedAuthorizer, UrnUtils.getUrn("urn:li:corpuser:domainScopedWriter"));
    sessionRef.set(session);
    return session;
  }

  private static Domains domains(Urn domain) {
    return new Domains().setDomains(new UrnArray(List.of(domain)));
  }

  @Nonnull
  private static EntityRegistry domainsPatchEntityRegistry() {
    return new TestEntityRegistry() {
      @Nonnull
      @Override
      public AspectTemplateEngine getAspectTemplateEngine() {
        Map<String, Template<? extends RecordTemplate>> aspectTemplateMap = new HashMap<>();
        aspectTemplateMap.put("domains", new DomainsTemplate());
        return new AspectTemplateEngine(aspectTemplateMap);
      }
    };
  }

  private static boolean containsPrivilege(
      Disjunctive<Conjunctive<PoliciesConfig.Privilege>> privileges,
      PoliciesConfig.Privilege privilege) {
    return privileges.stream().anyMatch(conjunct -> conjunct.contains(privilege));
  }

  /** Grants {@code MANAGE_DATA_PRODUCTS} on the given domains only, and nothing else. */
  private static AuthorizationSession dataProductManagerSession(Set<Urn> managedDomains) {
    Set<String> managed =
        managedDomains.stream().map(Urn::toString).collect(java.util.stream.Collectors.toSet());
    AuthorizationSession session = mock(AuthorizationSession.class);
    when(session.authorize(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              String privilege = invocation.getArgument(0);
              com.datahub.authorization.EntitySpec resource = invocation.getArgument(1);
              boolean allowed =
                  PoliciesConfig.MANAGE_DATA_PRODUCTS_PRIVILEGE.getType().equals(privilege)
                      && resource != null
                      && managed.contains(resource.getEntity());
              return new AuthorizationResult(
                  null,
                  allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                  null);
            });
    return session;
  }

  private static AuthorizationSession sessionAllowing(String privilegeType) {
    AuthorizationSession session = mock(AuthorizationSession.class);
    when(session.authorize(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              String privilege = invocation.getArgument(0);
              boolean allowed = privilegeType.equals(privilege);
              return new AuthorizationResult(
                  null,
                  allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                  null);
            });
    return session;
  }

  @Nonnull
  private static MCPItem domainsAddPatchItem(@Nonnull EntityRegistry registry, @Nonnull Urn domain)
      throws Exception {
    String encoded = domain.toString().replace("~", "~0").replace("/", "~1");
    String patchJson =
        "[{\"op\":\"add\",\"path\":\"/domains/" + encoded + "\",\"value\":\"" + domain + "\"}]";
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(DATASET_URN);
    mcp.setEntityType(DATASET_URN.getEntityType());
    mcp.setAspectName("domains");
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(GenericRecordUtils.serializePatch(OBJECT_MAPPER.readTree(patchJson)));
    return ProposedItem.builder().build(mcp, AUDIT_STAMP, registry);
  }
}
