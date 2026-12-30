package com.linkedin.metadata.aspect.hooks.migrations;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DOMAINS_ASPECT_NAME;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;

import com.datahub.util.RecordUtils;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.domain.DomainAssociation;
import com.linkedin.domain.Domains;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.aspect.hooks.DomainsSyncMutationHook;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.aspect.patch.builder.DomainsPatchBuilder;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.EntityServiceAspectRetriever;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.util.List;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A patch onto a domains row written before schema version 2 goes through the real write path: the
 * stored value is upgraded by {@link DomainsMigrationMutator} before the patch applies, and {@link
 * DomainsSyncMutationHook} then sees the domains that were already there.
 */
public class DomainsPatchOnUnmigratedRowTest {

  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,patched,PROD)");
  private static final Urn DOMAIN_A = UrnUtils.getUrn("urn:li:domain:a");
  private static final Urn DOMAIN_B = UrnUtils.getUrn("urn:li:domain:b");
  private static final Urn PROPAGATOR = UrnUtils.getUrn("urn:li:dataHubAction:propagator");

  private Database server;
  private EbeanAspectDao aspectDao;
  private EntityServiceImpl entityService;
  private OperationContext opContext;

  @DataProvider
  public Object[][] migrationEnabled() {
    return new Object[][] {{true}, {false}};
  }

  @Test(dataProvider = "migrationEnabled")
  public void patchAddingADomainKeepsTheOneAlreadyStored(boolean migrationEnabled) {
    setUp(migrationEnabled, "add");
    storeUnmigratedDomains(DOMAIN_A);

    ingest(new DomainsPatchBuilder().urn(DATASET).addDomain(DOMAIN_B, null, PROPAGATOR).build());

    Domains stored = storedDomains();
    assertEquals(stored.getDomains(), new UrnArray(DOMAIN_A, DOMAIN_B));
    assertEquals(
        stored.getDomainAssociations().stream().map(DomainAssociation::getDomain).toList(),
        List.of(DOMAIN_A, DOMAIN_B));
    assertEquals(storedSchemaVersion(), 2L);
  }

  @Test(dataProvider = "migrationEnabled")
  public void patchThatChangesNoDomainsStillMigratesTheRow(boolean migrationEnabled) {
    setUp(migrationEnabled, "noop");
    storeUnmigratedDomains(DOMAIN_A);

    ingest(new DomainsPatchBuilder().urn(DATASET).addDomain(DOMAIN_A, null).build());

    Domains stored = storedDomains();
    assertEquals(stored.getDomains(), new UrnArray(DOMAIN_A));
    assertEquals(
        stored.getDomainAssociations().stream().map(DomainAssociation::getDomain).toList(),
        List.of(DOMAIN_A));
    assertEquals(storedSchemaVersion(), 2L);
  }

  @DataProvider
  public Object[][] legacyDomainsPatches() {
    return new Object[][] {
      {
        "removeOne",
        PatchOperationType.REMOVE,
        DOMAIN_A,
        List.of(DOMAIN_A, DOMAIN_B),
        List.of(DOMAIN_B)
      },
      {"removeLast", PatchOperationType.REMOVE, DOMAIN_A, List.of(DOMAIN_A), List.of()},
      {"addOne", PatchOperationType.ADD, DOMAIN_B, List.of(DOMAIN_A), List.of(DOMAIN_A, DOMAIN_B)},
    };
  }

  /** As sent when a domain is deleted, to detach it from the assets in it. */
  @Test(dataProvider = "legacyDomainsPatches")
  public void patchOfTheLegacyFieldAppliesToBothFields(
      String name, PatchOperationType op, Urn domain, List<Urn> stored, List<Urn> expected) {
    for (boolean migrationEnabled : List.of(true, false)) {
      setUp(migrationEnabled, name);
      storeUnmigratedDomains(stored.toArray(Urn[]::new));

      GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
      patchOp.setOp(op.getValue());
      patchOp.setPath("/domains/" + domain);
      if (op == PatchOperationType.ADD) {
        patchOp.setValue(domain.toString());
      }
      EntitySpec spec = opContext.getEntityRegistry().getEntitySpec(DATASET_ENTITY_NAME);
      ingest(
          AspectsBatchImpl.builder()
              .retrieverContext(opContext.getRetrieverContext())
              .items(
                  List.of(
                      PatchItemImpl.builder()
                          .urn(DATASET)
                          .entitySpec(spec)
                          .aspectName(DOMAINS_ASPECT_NAME)
                          .aspectSpec(spec.getAspectSpec(DOMAINS_ASPECT_NAME))
                          .patch(
                              GenericJsonPatch.builder()
                                  .patch(List.of(patchOp))
                                  .build()
                                  .getJsonPatch())
                          .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                          .build(opContext.getEntityRegistry())))
              .build(opContext));

      Domains result = storedDomains();
      assertEquals(result.getDomains(), new UrnArray(expected));
      assertEquals(
          result.getDomainAssociations().stream().map(DomainAssociation::getDomain).toList(),
          expected);
      assertEquals(storedSchemaVersion(), 2L);
    }
  }

  private void setUp(boolean migrationEnabled, String name) {
    server =
        EbeanTestUtils.createTestServer(
            getClass().getSimpleName() + "_" + name + "_" + migrationEnabled);
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageResolver.forSingleEbeanDatabase(server),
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
            new EntityServiceConfiguration(),
            mock(MetricUtils.class));
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));

    AspectMigrationMutatorChain chain =
        new AspectMigrationMutatorChain(List.of(new DomainsMigrationMutator()), migrationEnabled);
    chain.setConfig(
        AspectPluginConfig.builder()
            .className(AspectMigrationMutatorChain.class.getName())
            .enabled(true)
            .supportedOperations(List.of("*"))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build());
    DomainsSyncMutationHook domainsHook = new DomainsSyncMutationHook();
    domainsHook.setConfig(
        AspectPluginConfig.builder()
            .className(DomainsSyncMutationHook.class.getName())
            .enabled(true)
            .supportedOperations(List.of("UPSERT", "PATCH"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName("*")
                        .aspectName(DOMAINS_ASPECT_NAME)
                        .build()))
            .build());
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(List.of(chain, domainsHook)).when(registry).getAllMutationHooks();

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
            ctx ->
                ((EntityServiceAspectRetriever) ctx.getAspectRetriever())
                    .setSystemOperationContext(ctx),
            null);
  }

  /** Writes {@code domains} through the service, then rewrites the row as it looked before v2. */
  private void storeUnmigratedDomains(Urn... domains) {
    ingest(
        new MetadataChangeProposal()
            .setEntityUrn(DATASET)
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(DOMAINS_ASPECT_NAME)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(
                GenericRecordUtils.serializeAspect(
                    new Domains().setDomains(new UrnArray(List.of(domains))))));
    int updated =
        server
            .sqlUpdate(
                "UPDATE metadata_aspect_v2 SET metadata = :metadata, systemmetadata = :sm"
                    + " WHERE urn = :urn AND aspect = :aspect AND version = 0")
            .setParameter(
                "metadata",
                RecordUtils.toJsonString(new Domains().setDomains(new UrnArray(List.of(domains)))))
            .setParameter(
                "sm",
                RecordUtils.toJsonString(
                    new SystemMetadata().setRunId("no-run-id-provided").setLastObserved(1L)))
            .setParameter("urn", DATASET.toString())
            .setParameter("aspect", DOMAINS_ASPECT_NAME)
            .execute();
    assertEquals(updated, 1);
  }

  private void ingest(MetadataChangeProposal mcp) {
    ingest(
        AspectsBatchImpl.builder()
            .mcps(
                List.of(mcp),
                AuditStampUtils.createDefaultAuditStamp(),
                opContext.getRetrieverContext())
            .build(opContext));
  }

  private void ingest(AspectsBatchImpl batch) {
    entityService.ingestProposal(opContext, batch, false);
  }

  private EntityAspect storedRow() {
    return aspectDao.getAspect(opContext, DATASET.toString(), DOMAINS_ASPECT_NAME, 0);
  }

  private Domains storedDomains() {
    return RecordUtils.toRecordTemplate(Domains.class, storedRow().getMetadata());
  }

  private long storedSchemaVersion() {
    return RecordUtils.toRecordTemplate(SystemMetadata.class, storedRow().getSystemMetadata())
        .getSchemaVersion();
  }
}
