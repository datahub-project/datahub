package com.linkedin.metadata.aspect.hooks.migrations;

import static com.linkedin.metadata.Constants.DOMAINS_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.domain.DomainAssociation;
import com.linkedin.domain.DomainAssociationArray;
import com.linkedin.domain.Domains;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.ReadItem;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.aspect.hooks.DomainsSyncMutationHook;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.SystemMetadata;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DomainsMigrationMutatorTest {

  private static final Urn DOMAIN_A = UrnUtils.getUrn("urn:li:domain:a");
  private static final Urn DOMAIN_B = UrnUtils.getUrn("urn:li:domain:b");
  private static final Urn DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");

  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void setUp() {
    EntityRegistry entityRegistry = mock(EntityRegistry.class);
    AspectRetriever mockAspectRetriever = mock(AspectRetriever.class);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
    retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(mockAspectRetriever);
  }

  @Test
  public void testTransform_backfillsAssociationsFromDomains() {
    DomainsMigrationMutator mutator = new DomainsMigrationMutator();

    Domains original = makeDomains(DOMAIN_A, DOMAIN_B);

    RecordTemplate result = mutator.transform(original, retrieverContext);

    assertNotNull(result);
    Domains migrated = new Domains(result.data());
    assertTrue(migrated.hasDomainAssociations());
    DomainAssociationArray assocs = migrated.getDomainAssociations();
    assertEquals(assocs.size(), 2);
    assertEquals(assocs.get(0).getDomain(), DOMAIN_A);
    assertEquals(assocs.get(1).getDomain(), DOMAIN_B);
    // Empty attribution
    assertTrue(!assocs.get(0).hasAttribution());
  }

  @Test
  public void testTransform_emptyDomains_returnsCopy() {
    DomainsMigrationMutator mutator = new DomainsMigrationMutator();

    Domains original = makeDomains();

    RecordTemplate result = mutator.transform(original, retrieverContext);

    // Still returns a copy so version gets bumped
    assertNotNull(result);
    Domains migrated = new Domains(result.data());
    assertTrue(!migrated.hasDomainAssociations() || migrated.getDomainAssociations().isEmpty());
  }

  @Test
  public void testTransform_associationsAlreadyPresent_keepsThem() {
    DomainsMigrationMutator mutator = new DomainsMigrationMutator();

    DomainAssociation existingAssoc = new DomainAssociation();
    existingAssoc.setDomain(DOMAIN_A);
    existingAssoc.setContext("user-set");

    Domains original = makeDomains(DOMAIN_A);
    original.setDomainAssociations(new DomainAssociationArray(List.of(existingAssoc)));

    RecordTemplate result = mutator.transform(original, retrieverContext);

    assertNotNull(result);
    Domains migrated = new Domains(result.data());
    assertEquals(migrated.getDomainAssociations().size(), 1);
    assertEquals(migrated.getDomainAssociations().get(0).getContext(), "user-set");
  }

  @Test
  public void testTransform_doesNotMutateOriginal() {
    DomainsMigrationMutator mutator = new DomainsMigrationMutator();

    Domains original = makeDomains(DOMAIN_A);

    mutator.transform(original, retrieverContext);

    // Original should not have domainAssociations set
    assertTrue(!original.hasDomainAssociations());
  }

  @Test
  public void testAspectNameAndVersions() {
    DomainsMigrationMutator mutator = new DomainsMigrationMutator();
    assertEquals(mutator.getAspectName(), "domains");
    assertEquals(mutator.getSourceVersion(), 1L);
    assertEquals(mutator.getTargetVersion(), 2L);
  }

  @Test
  public void testWriteMigration_leavesAssociationsUnsetAndBumpsVersion() {
    Domains proposed = makeDomains(DOMAIN_A);
    ChangeMCP item = makeChangeMCP(proposed, null);

    chain()
        .applyWriteMutation(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
        .toList();

    assertFalse(proposed.hasDomainAssociations());
    assertEquals((long) item.getSystemMetadata().getSchemaVersion(), 2L);
  }

  @Test
  public void testReadMigration_backfillsAssociations() {
    Domains stored = makeDomains(DOMAIN_A);
    ChangeMCP item = makeChangeMCP(stored, null);

    chain()
        .applyReadMutation(OperationFingerprint.EMPTY, List.<ReadItem>of(item), retrieverContext)
        .toList();

    assertEquals(stored.getDomainAssociations().size(), 1);
    assertEquals(stored.getDomainAssociations().get(0).getDomain(), DOMAIN_A);
    assertEquals((long) item.getSystemMetadata().getSchemaVersion(), 2L);
  }

  @Test
  public void testDomainsOnlyWrite_keepsStoredAttribution() {
    DomainAssociation attributed = association(DOMAIN_A, attribution(Map.of()));
    DomainAssociation propagated = association(DOMAIN_B, attribution(Map.of("propagated", "true")));
    Domains previous = makeDomains(DOMAIN_A, DOMAIN_B);
    previous.setDomainAssociations(new DomainAssociationArray(List.of(attributed, propagated)));

    Domains proposed = makeDomains(DOMAIN_A, DOMAIN_B);
    ChangeMCP item = makeChangeMCP(proposed, previous);

    chain()
        .applyWriteMutation(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
        .toList();
    syncHook()
        .applyWriteMutation(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
        .toList();

    assertEquals(proposed.getDomainAssociations(), previous.getDomainAssociations());
    assertEquals(proposed.getDomains(), new UrnArray(List.of(DOMAIN_A, DOMAIN_B)));
  }

  private static AspectMigrationMutatorChain chain() {
    AspectMigrationMutatorChain chain =
        new AspectMigrationMutatorChain(List.of(new DomainsMigrationMutator()));
    chain.setConfig(
        AspectPluginConfig.builder()
            .className(AspectMigrationMutatorChain.class.getName())
            .enabled(true)
            .supportedOperations(List.of("*"))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build());
    return chain;
  }

  private static DomainsSyncMutationHook syncHook() {
    return new DomainsSyncMutationHook()
        .setConfig(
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
  }

  /** A v1 write: system metadata without a schema version. */
  private static ChangeMCP makeChangeMCP(Domains proposed, @Nullable Domains previous) {
    EntitySpec entitySpec = mock(EntitySpec.class);
    when(entitySpec.getName()).thenReturn("dataset");
    AspectSpec aspectSpec = mock(AspectSpec.class);
    when(aspectSpec.getName()).thenReturn(DOMAINS_ASPECT_NAME);
    when(aspectSpec.getSchemaVersion()).thenReturn(2L);
    SystemMetadata systemMetadata = new SystemMetadata();

    ChangeMCP item = mock(ChangeMCP.class);
    when(item.getUrn()).thenReturn(DATASET_URN);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getEntitySpec()).thenReturn(entitySpec);
    when(item.getAspectSpec()).thenReturn(aspectSpec);
    when(item.getAspectName()).thenReturn(DOMAINS_ASPECT_NAME);
    when(item.getRecordTemplate()).thenReturn(proposed);
    when(item.getSystemMetadata()).thenReturn(systemMetadata);
    when(item.getAspect(Domains.class)).thenReturn(proposed);
    when(item.getPreviousAspect(Domains.class)).thenReturn(previous);
    return item;
  }

  private static DomainAssociation association(Urn domain, MetadataAttribution attribution) {
    return new DomainAssociation().setDomain(domain).setAttribution(attribution);
  }

  private static MetadataAttribution attribution(Map<String, String> sourceDetail) {
    return new MetadataAttribution()
        .setTime(1L)
        .setActor(UrnUtils.getUrn("urn:li:corpuser:alice"))
        .setSource(UrnUtils.getUrn("urn:li:dataHubAction:test"))
        .setSourceDetail(new StringMap(sourceDetail));
  }

  private static Domains makeDomains(Urn... urns) {
    Domains domains = new Domains();
    domains.setDomains(new UrnArray(List.of(urns)));
    return domains;
  }
}
