package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.ASPECT_LATEST_VERSION;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.plugins.auth.authorization.Authorizer;
import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Outcome;
import com.linkedin.metadata.entity.RetiredReferenceRemover.Result;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.metadata.context.ValidationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.sql.Timestamp;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * {@link RetiredReferenceRemover} through a real {@link EntityServiceImpl} on H2, with the registry
 * retiring an entity type: every other write keeps the stored references to that type, which reads
 * drop, so only the remover's writes can remove one. The stored rows are checked raw, since reads
 * drop those references.
 */
public class RetiredReferenceRemoverTest {

  private static final AuditStamp AUDIT_STAMP = AuditStampUtils.createDefaultAuditStamp();
  private static final Urn DATASET = UrnUtils.getUrn(DATASET_URN);
  private static final String USER = "urn:li:corpuser:datahub";
  private static final String OTHER_USER = "urn:li:corpuser:other";
  private static final String OTHER_RETIRED = "urn:li:" + RETIRED_ENTITY_TYPE + ":retired-2";

  /** A reference to an entity type only a newer version knows, which tolerance keeps. */
  private static final String NEWER = "urn:li:entityFromNewerBuild:bot";

  private static final int MAX_ATTEMPTS = 3;

  private EbeanAspectDao aspectDao;
  private EntityServiceImpl entityService;
  private EntityRegistry registry;
  private OperationContext opContext;
  private RetiredReferenceRemover remover;

  @BeforeMethod
  public void setup() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    Database server =
        EbeanTestUtils.createTestServer(RetiredReferenceRemoverTest.class.getSimpleName());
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
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    // If-Version-Match is checked by this pre-commit validator, as in GMS.
    doReturn(
            List.of(
                new ConditionalWriteValidator()
                    .setConfig(
                        AspectPluginConfig.builder()
                            .className(ConditionalWriteValidator.class.getName())
                            .enabled(true)
                            .supportedOperations(List.of("CREATE", "UPSERT", "UPDATE", "PATCH"))
                            .supportedEntityAspectNames(
                                List.of(AspectPluginConfig.EntityAspectName.ALL))
                            .build())))
        .when(registry)
        .getAllAspectPayloadValidators();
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
    remover = new RetiredReferenceRemover(entityService, MAX_ATTEMPTS);
  }

  @AfterMethod
  public void cleanup() {
    UnknownDataHandlingsForTests.reset();
    EbeanTestUtils.shutdownDatabaseFromAspectDao(aspectDao);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testARemovedReferenceStaysRemoved(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    storeRaw(ownership(USER, RETIRED_ENTITY_URN));

    Result result =
        remover.remove(opContext, DATASET, OWNERSHIP_ASPECT_NAME, removing(RETIRED_ENTITY_URN));

    assertEquals(result, new Result(Outcome.REMOVED, 0, null));
    assertEquals(storedOwners(), List.of(USER));
    assertEquals(storedVersion(), "2");

    // Later writes, which put back stored retired references, have none to put back.
    ingestAsTheConsumerDoes(ownership(USER, OTHER_USER));
    assertEquals(storedOwners(), List.of(USER, OTHER_USER));
  }

  /** Without the flag the merge puts the reference back, so no API caller can remove one. */
  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testNoApiCallerCanRemoveARetiredReference(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    storeRaw(ownership(USER, RETIRED_ENTITY_URN));
    OperationContext cleanup = opContext.withRetiredReferenceRemoval();
    OperationContext userSession =
        opContext.asSession(
            RequestContext.TEST, Authorizer.EMPTY, TestOperationContexts.TEST_USER_AUTH);

    // The MCE consumer writes with the system context, which doesn't carry the flag.
    ingestAsTheConsumerDoes(ownership(USER));
    assertEquals(storedOwners(), List.of(USER, RETIRED_ENTITY_URN));

    // A request's session made from a context with the flag doesn't inherit it, whoever
    // authenticated it, the system included.
    for (OperationContext session :
        List.of(
            cleanup.asSession(
                RequestContext.TEST, Authorizer.EMPTY, TestOperationContexts.TEST_USER_AUTH),
            cleanup.asSession(
                RequestContext.TEST, Authorizer.EMPTY, cleanup.getSessionAuthentication()))) {
      ingestAsARequestDoes(session, ownership(USER));
      assertEquals(storedOwners(), List.of(USER, RETIRED_ENTITY_URN));
    }

    // A context that isn't system-authenticated is not trusted with it, however it got it.
    OperationContext flaggedUserSession =
        userSession.toBuilder()
            .validationContext(ValidationContext.builder().removesRetiredReferences(true).build())
            .build(userSession.getSessionActorContext(), false);
    assertTrue(flaggedUserSession.getValidationContext().isRemovesRetiredReferences());
    ingestAsARequestDoes(flaggedUserSession, ownership(USER));
    assertEquals(storedOwners(), List.of(USER, RETIRED_ENTITY_URN));
    expectThrows(
        IllegalStateException.class,
        () ->
            remover.remove(
                userSession, DATASET, OWNERSHIP_ASPECT_NAME, removing(RETIRED_ENTITY_URN)));
    assertEquals(storedOwners(), List.of(USER, RETIRED_ENTITY_URN));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testAConcurrentWriteIsRetriedAndKept(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    storeRaw(ownership(USER, RETIRED_ENTITY_URN));
    AtomicInteger edits = new AtomicInteger();

    Result result =
        remover.remove(
            opContext,
            DATASET,
            OWNERSHIP_ASPECT_NAME,
            stored -> {
              if (edits.getAndIncrement() == 0) {
                // Between the remover's read and its write, a client writes back what it read
                // (without the retired owner, which the merge puts back) and an owner of its own.
                ingestAsTheConsumerDoes(ownership(USER, OTHER_USER));
              }
              return removing(RETIRED_ENTITY_URN).apply(stored);
            });

    assertEquals(result, new Result(Outcome.REMOVED, 1, null));
    assertEquals(storedOwners(), List.of(USER, OTHER_USER));
    // The first edit, the retry's and the read-back's.
    assertEquals(edits.get(), 3);
  }

  @Test
  public void testGivesUpWhenEveryAttemptMeetsAConcurrentWrite() {
    storeRaw(ownership(USER, RETIRED_ENTITY_URN));
    AtomicInteger edits = new AtomicInteger();

    Result result =
        remover.remove(
            opContext,
            DATASET,
            OWNERSHIP_ASPECT_NAME,
            stored -> {
              ingestAsTheConsumerDoes(ownership(USER, "urn:li:corpuser:writer-" + edits.get()));
              edits.incrementAndGet();
              return removing(RETIRED_ENTITY_URN).apply(stored);
            });

    assertEquals(result, new Result(Outcome.GAVE_UP, MAX_ATTEMPTS, null));
    assertEquals(edits.get(), MAX_ATTEMPTS);
    // The last writer's change stands; the retired owner is still there for a later run.
    assertEquals(storedOwners(), List.of(USER, RETIRED_ENTITY_URN, "urn:li:corpuser:writer-2"));
  }

  @Test
  public void testNeedsAtLeastOneAttempt() {
    expectThrows(
        IllegalArgumentException.class, () -> new RetiredReferenceRemover(entityService, 0));
  }

  @Test
  public void testNothingToRemove() {
    assertEquals(
        remover.remove(opContext, DATASET, OWNERSHIP_ASPECT_NAME, removing(RETIRED_ENTITY_URN)),
        new Result(Outcome.NOTHING_TO_REMOVE, 0, null));

    storeRaw(ownership(USER));
    assertEquals(
        remover.remove(opContext, DATASET, OWNERSHIP_ASPECT_NAME, removing(RETIRED_ENTITY_URN)),
        new Result(Outcome.NOTHING_TO_REMOVE, 0, null));
    assertEquals(storedVersion(), "1", "nothing was written");
  }

  /**
   * The flag drops only the stored references to retired types; ones to types only a newer version
   * knows are kept as for any write.
   */
  @Test
  public void testOtherUnknownReferencesAreStillKept() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    storeRaw(ownership(USER, RETIRED_ENTITY_URN, NEWER));

    // A write as read, without either reference.
    ingestAsARequestDoes(opContext.withRetiredReferenceRemoval(), ownership(USER));

    assertEquals(storedOwners(), List.of(USER, NEWER));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testAddingARetiredReferenceIsStillRejected(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    storeRaw(ownership(USER, RETIRED_ENTITY_URN));

    expectThrows(
        ValidationException.class,
        () ->
            ingestAsARequestDoes(
                opContext.withRetiredReferenceRemoval(),
                ownership(USER, RETIRED_ENTITY_URN, OTHER_RETIRED)));
    Result result =
        remover.remove(
            opContext,
            DATASET,
            OWNERSHIP_ASPECT_NAME,
            stored -> {
              ((Ownership) stored).getOwners().add(owner(OTHER_RETIRED));
              return true;
            });

    assertEquals(result.outcome(), Outcome.REJECTED);
    assertNotNull(result.rejection());
    assertEquals(storedOwners(), List.of(USER, RETIRED_ENTITY_URN));
    assertEquals(storedVersion(), "1");
  }

  /** The read-back applies the edit again: anything it would still remove is reported. */
  @Test
  public void testStillPresentWhenTheReadBackFindsMoreToRemove() {
    // Tolerance accepts a write that keeps a urn of an unregistered type; strict validation
    // doesn't, so there the edit has to remove every retired reference of the aspect at once.
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    storeRaw(ownership(USER, RETIRED_ENTITY_URN, OTHER_RETIRED));

    // Removes one retired owner per call.
    Result result =
        remover.remove(
            opContext,
            DATASET,
            OWNERSHIP_ASPECT_NAME,
            stored ->
                ((Ownership) stored)
                    .getOwners()
                    .removeIf(
                        new Predicate<>() {
                          private boolean removed;

                          @Override
                          public boolean test(Owner owner) {
                            if (removed
                                || !owner.getOwner().getEntityType().equals(RETIRED_ENTITY_TYPE)) {
                              return false;
                            }
                            removed = true;
                            return true;
                          }
                        }));

    assertEquals(result, new Result(Outcome.STILL_PRESENT, 0, null));
    assertEquals(storedOwners(), List.of(USER, OTHER_RETIRED));
  }

  private static RetiredReferenceRemover.Edit removing(String urn) {
    return stored ->
        ((Ownership) stored).getOwners().removeIf(o -> o.getOwner().toString().equals(urn));
  }

  /** A row as written before the entity type was retired, so it bypasses today's write path. */
  private void storeRaw(Ownership ownership) {
    EntityAspect row =
        EntityAspect.builder()
            .urn(DATASET.toString())
            .aspect(OWNERSHIP_ASPECT_NAME)
            .version(ASPECT_LATEST_VERSION)
            .metadata(RecordUtils.toJsonString(ownership))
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

  /** As the MCE consumer writes a proposal: system context, synchronous, no request context. */
  private void ingestAsTheConsumerDoes(Ownership ownership) {
    assertNotNull(entityService.ingestProposal(opContext, upsert(ownership), AUDIT_STAMP, false));
  }

  /** As an API request writes: a rejected write fails it. */
  private void ingestAsARequestDoes(OperationContext context, Ownership ownership) {
    entityService.ingestProposal(
        context,
        AspectsBatchImpl.builder()
            .mcps(List.of(upsert(ownership)), AUDIT_STAMP, context.getRetrieverContext())
            .failsOnRejection(true)
            .build(context),
        false);
  }

  /** The stored row, not a read: reads drop urns of retired types. */
  private List<String> storedOwners() {
    return stored().getOwners().stream().map(owner -> owner.getOwner().toString()).toList();
  }

  private Ownership stored() {
    return RecordUtils.toRecordTemplate(Ownership.class, storedRow().getMetadata());
  }

  private String storedVersion() {
    return RecordUtils.toRecordTemplate(
            com.linkedin.mxe.SystemMetadata.class, storedRow().getSystemMetadata())
        .getVersion();
  }

  private EntityAspect storedRow() {
    EntityAspect row =
        aspectDao.getAspect(
            opContext, DATASET.toString(), OWNERSHIP_ASPECT_NAME, ASPECT_LATEST_VERSION);
    assertNotNull(row);
    return row;
  }

  private static MetadataChangeProposal upsert(RecordTemplate aspect) {
    return new MetadataChangeProposal()
        .setEntityUrn(DATASET)
        .setEntityType(DATASET.getEntityType())
        .setAspectName(OWNERSHIP_ASPECT_NAME)
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(aspect));
  }

  private static Ownership ownership(String... owners) {
    OwnerArray array = new OwnerArray();
    for (String owner : owners) {
      array.add(owner(owner));
    }
    return new Ownership().setOwners(array);
  }

  private static Owner owner(String urn) {
    return new Owner().setOwner(UrnUtils.getUrn(urn)).setType(OwnershipType.DATAOWNER);
  }
}
