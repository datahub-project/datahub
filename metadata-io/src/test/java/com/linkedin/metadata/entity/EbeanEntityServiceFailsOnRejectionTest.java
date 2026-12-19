package com.linkedin.metadata.entity;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.identity.CorpUserInfo;
import com.linkedin.metadata.AspectGenerationUtils;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspectValidator;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.validation.CreateIfNotExistsValidator;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.validation.AspectSizeExceededException;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A batch that fails on rejection fails a write that pre-commit validation or the aspect size limit
 * rejects, as an API request does, on every write path. Without the flag, a caller without a
 * request context gets the write left out, as before. A write that changes nothing isn't a
 * rejection.
 */
public class EbeanEntityServiceFailsOnRejectionTest {

  private static final AuditStamp AUDIT_STAMP = AspectGenerationUtils.createAuditStamp();
  private static final String CORP_USER_INFO =
      AspectGenerationUtils.getAspectName(new CorpUserInfo());
  private static final String STATUS = AspectGenerationUtils.getAspectName(new Status());

  // Rejects every status write as oversized.
  private static final SystemAspectValidator STATUS_TOO_LARGE =
      (systemAspect, serialized) -> {
        if (STATUS.equals(systemAspect.getAspectName())) {
          throw new AspectSizeExceededException(
              "PRE_DB_WRITE", 2, 1, systemAspect.getUrn().toString(), STATUS);
        }
      };

  private final List<EbeanAspectDao> aspectDaos = new ArrayList<>();

  @AfterMethod
  public void shutDownDatabases() {
    aspectDaos.forEach(EbeanTestUtils::shutdownDatabaseFromAspectDao);
    aspectDaos.clear();
  }

  @DataProvider
  public Object[][] writePaths() {
    // Optimistic locking, scoped retry.
    return new Object[][] {{false, false}, {true, false}, {true, true}};
  }

  @DataProvider
  public Object[][] fullBatchWritePaths() {
    // Without scoped retry. The scoped path doesn't leave an oversized write out without the flag
    // either: it has no result for that write, and fails on reading the results.
    return new Object[][] {{false, false}, {true, false}};
  }

  @Test(dataProvider = "writePaths")
  public void testAPreCommitRejectionFailsABatchThatFailsOnRejection(
      boolean optimisticLocking, boolean scopedRetry) {
    final Service service = service("precommit", optimisticLocking, scopedRetry, List.of());
    final Urn user = UrnUtils.getUrn("urn:li:corpuser:precommit" + optimisticLocking + scopedRetry);
    service.write(user, CORP_USER_INFO, userInfo("first"), ChangeType.UPSERT, false);

    // A CREATE of an aspect that exists is rejected before the commit.
    assertThrows(
        ValidationException.class,
        () -> service.write(user, CORP_USER_INFO, userInfo("second"), ChangeType.CREATE, true));
    assertEquals(service.storedUserInfo(user).getFullName(), "first");
  }

  @Test(dataProvider = "writePaths")
  public void testAPreCommitRejectionIsLeftOutWithoutTheFlag(
      boolean optimisticLocking, boolean scopedRetry) {
    final Service service = service("precommitoff", optimisticLocking, scopedRetry, List.of());
    final Urn user =
        UrnUtils.getUrn("urn:li:corpuser:precommitoff" + optimisticLocking + scopedRetry);
    service.write(user, CORP_USER_INFO, userInfo("first"), ChangeType.UPSERT, false);

    assertFalse(
        writes(
            service.write(user, CORP_USER_INFO, userInfo("second"), ChangeType.CREATE, false),
            CORP_USER_INFO));
    assertEquals(service.storedUserInfo(user).getFullName(), "first");
  }

  @Test(dataProvider = "writePaths")
  public void testAPreCommitRejectionFailsAProposalThatFailsOnRejection(
      boolean optimisticLocking, boolean scopedRetry) {
    // ingestProposal rebuilds the batch before it writes; the flag has to survive that.
    final Service service = service("proposal", optimisticLocking, scopedRetry, List.of());
    final Urn user = UrnUtils.getUrn("urn:li:corpuser:proposal" + optimisticLocking + scopedRetry);
    service.write(user, CORP_USER_INFO, userInfo("first"), ChangeType.UPSERT, false);

    assertThrows(
        ValidationException.class,
        () -> service.propose(user, CORP_USER_INFO, userInfo("second"), ChangeType.CREATE, true));
    assertEquals(service.storedUserInfo(user).getFullName(), "first");
  }

  @Test(dataProvider = "writePaths")
  public void testAPreCommitRejectionIsLeftOutOfAProposalWithoutTheFlag(
      boolean optimisticLocking, boolean scopedRetry) {
    final Service service = service("proposaloff", optimisticLocking, scopedRetry, List.of());
    final Urn user =
        UrnUtils.getUrn("urn:li:corpuser:proposaloff" + optimisticLocking + scopedRetry);
    service.write(user, CORP_USER_INFO, userInfo("first"), ChangeType.UPSERT, false);

    service.propose(user, CORP_USER_INFO, userInfo("second"), ChangeType.CREATE, false);

    assertEquals(service.storedUserInfo(user).getFullName(), "first");
  }

  @Test(dataProvider = "writePaths")
  public void testAnOversizedAspectFailsABatchThatFailsOnRejection(
      boolean optimisticLocking, boolean scopedRetry) {
    final Service service =
        service("oversized", optimisticLocking, scopedRetry, List.of(STATUS_TOO_LARGE));
    final Urn user = UrnUtils.getUrn("urn:li:corpuser:oversized" + optimisticLocking + scopedRetry);

    assertThrows(
        ValidationException.class,
        () -> service.write(user, STATUS, new Status().setRemoved(true), ChangeType.UPSERT, true));
    assertNull(service.stored(user, STATUS));
  }

  @Test(dataProvider = "fullBatchWritePaths")
  public void testAnOversizedAspectIsLeftOutWithoutTheFlag(
      boolean optimisticLocking, boolean scopedRetry) {
    final Service service =
        service("oversizedoff", optimisticLocking, scopedRetry, List.of(STATUS_TOO_LARGE));
    final Urn user =
        UrnUtils.getUrn("urn:li:corpuser:oversizedoff" + optimisticLocking + scopedRetry);

    assertFalse(
        writes(
            service.write(user, STATUS, new Status().setRemoved(true), ChangeType.UPSERT, false),
            STATUS));
    assertNull(service.stored(user, STATUS));
  }

  @Test(dataProvider = "writePaths")
  public void testAWriteThatChangesNothingDoesNotFailABatchThatFailsOnRejection(
      boolean optimisticLocking, boolean scopedRetry) {
    final Service service = service("noop", optimisticLocking, scopedRetry, List.of());
    final Urn user = UrnUtils.getUrn("urn:li:corpuser:noop" + optimisticLocking + scopedRetry);
    service.write(user, CORP_USER_INFO, userInfo("same"), ChangeType.UPSERT, true);

    service.write(user, CORP_USER_INFO, userInfo("same"), ChangeType.UPSERT, true);

    assertEquals(service.storedUserInfo(user).getFullName(), "same");
  }

  @Test
  public void testARejectionOnTheScopedRetryFailsABatchThatFailsOnRejection() {
    // Status writes are rejected once the first attempt has lost its compare-and-set.
    final AtomicBoolean conflicted = new AtomicBoolean();
    final SystemAspectValidator tooLargeAfterTheConflict =
        (systemAspect, serialized) -> {
          if (conflicted.get()) {
            STATUS_TOO_LARGE.validatePayload(systemAspect, serialized);
          }
        };
    final Service service = service("retry", true, true, List.of(tooLargeAfterTheConflict));
    final Urn user = UrnUtils.getUrn("urn:li:corpuser:retry");
    service.write(user, STATUS, new Status().setRemoved(false), ChangeType.UPSERT, false);
    doAnswer(
            invocation -> {
              if (conflicted.compareAndSet(false, true)) {
                return Optional.empty();
              }
              return invocation.callRealMethod();
            })
        .when(service.aspectDao())
        .updateAspectConditional(any(), any(), any(), any());

    assertThrows(
        ValidationException.class,
        () -> service.write(user, STATUS, new Status().setRemoved(true), ChangeType.UPSERT, true));
    assertTrue(conflicted.get());
    assertFalse(new Status(service.stored(user, STATUS).data()).isRemoved());
  }

  /**
   * Whether the results hold a write of the aspect (a write of the entity's key may be there too).
   */
  private static boolean writes(final List<UpdateAspectResult> results, final String aspectName) {
    return results.stream().anyMatch(r -> aspectName.equals(r.getRequest().getAspectName()));
  }

  private static CorpUserInfo userInfo(final String fullName) {
    return AspectGenerationUtils.createCorpUserInfo(fullName + "@test.com").setFullName(fullName);
  }

  private record Service(
      EbeanAspectDao aspectDao, EntityServiceImpl entityService, OperationContext opContext) {

    List<UpdateAspectResult> write(
        final Urn urn,
        final String aspectName,
        final RecordTemplate value,
        final ChangeType changeType,
        final boolean failsOnRejection) {
      return entityService.ingestAspects(
          opContext,
          AspectsBatchImpl.builder()
              .one(
                  ChangeItemImpl.builder()
                      .urn(urn)
                      .aspectName(aspectName)
                      .changeType(changeType)
                      .recordTemplate(value)
                      .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                      .auditStamp(AUDIT_STAMP)
                      .build(opContext.getAspectRetriever()),
                  opContext.getRetrieverContext())
              .failsOnRejection(failsOnRejection)
              .build(opContext),
          true,
          true);
    }

    List<IngestResult> propose(
        final Urn urn,
        final String aspectName,
        final RecordTemplate value,
        final ChangeType changeType,
        final boolean failsOnRejection) {
      return entityService.ingestProposal(
          opContext,
          AspectsBatchImpl.builder()
              .one(
                  ChangeItemImpl.builder()
                      .urn(urn)
                      .aspectName(aspectName)
                      .changeType(changeType)
                      .recordTemplate(value)
                      .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                      .auditStamp(AUDIT_STAMP)
                      .build(opContext.getAspectRetriever()),
                  opContext.getRetrieverContext())
              .failsOnRejection(failsOnRejection)
              .build(opContext),
          false);
    }

    RecordTemplate stored(final Urn urn, final String aspectName) {
      return entityService.getLatestAspect(opContext, urn, aspectName);
    }

    CorpUserInfo storedUserInfo(final Urn urn) {
      return new CorpUserInfo(stored(urn, CORP_USER_INFO).data());
    }
  }

  /**
   * The test registry, with the pre-commit validator that rejects a CREATE of an existing aspect.
   */
  private static EntityRegistry registry() {
    final EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    final List<AspectPayloadValidator> validators =
        new ArrayList<>(registry.getAllAspectPayloadValidators());
    validators.add(
        new CreateIfNotExistsValidator()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(CreateIfNotExistsValidator.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of(ChangeType.CREATE.toString()))
                    .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                    .build()));
    doReturn(validators).when(registry).getAllAspectPayloadValidators();
    return registry;
  }

  private Service service(
      final String name,
      final boolean optimisticLocking,
      final boolean scopedRetry,
      final List<SystemAspectValidator> validators) {
    final EbeanAspectDao aspectDao =
        spy(
            new EbeanAspectDao(
                PrimaryStorageTestUtils.ebeanResolver(
                    EbeanTestUtils.createTestServer(
                        EbeanEntityServiceFailsOnRejectionTest.class.getSimpleName()
                            + name
                            + optimisticLocking
                            + scopedRetry)),
                EbeanConfiguration.builder()
                    .optimisticLockingEnabled(optimisticLocking)
                    .scopedRetryEnabled(scopedRetry)
                    .build(),
                mock(MetricUtils.class),
                validators,
                null,
                optimisticLocking));
    aspectDao.setWritable(true);
    aspectDaos.add(aspectDao);
    final EntityServiceImpl entityService =
        new EntityServiceImpl(
            aspectDao,
            // Futures done at once: a write left out is reported as a failed proposal.
            mock(
                EventProducer.class,
                invocation ->
                    Future.class.isAssignableFrom(invocation.getMethod().getReturnType())
                        ? CompletableFuture.completedFuture(null)
                        : RETURNS_DEFAULTS.answer(invocation)),
            new PreProcessHooks(),
            new EntityServiceConfiguration()
                .setAlwaysEmitChangeLog(false)
                .setCdcModeChangeLog(false)
                .setEnableBrowseV2(true),
            null);
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));
    final EntityRegistry registry = registry();
    final OperationContext opContext =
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
            null,
            null,
            null);
    assertNull(opContext.getRequestContext());
    assertEquals(aspectDao.isOptimisticLockingEnabled(), optimisticLocking);
    assertEquals(aspectDao.isScopedRetryEnabled(), optimisticLocking && scopedRetry);
    return new Service(aspectDao, entityService, opContext);
  }
}
