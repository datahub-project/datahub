package com.linkedin.metadata.entity;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.FormAssociation;
import com.linkedin.common.FormAssociationArray;
import com.linkedin.common.Forms;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.AspectGenerationUtils;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Form reference cleanup with conditional reference writes on, against a real store: search only
 * names the assets, and the forms writes go through a spy of the entity service that can reject or
 * fail one asset's write, or run an event right before or after it.
 */
public class DeleteEntityServiceFormCleanupTest {

  private static final AuditStamp AUDIT_STAMP = AspectGenerationUtils.createAuditStamp();
  private static final Urn FORM = UrnUtils.getUrn("urn:li:form:f1");
  private static final Urn FORM_TEST = UrnUtils.getUrn("urn:li:test:f1Assignment");
  private static final Urn D1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d1,PROD)");
  private static final Urn D2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d2,PROD)");
  private static final Urn D3 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d3,PROD)");

  private EbeanAspectDao aspectDao;
  private EntityServiceImpl store;
  private OperationContext opContext;
  private EntitySearchService searchService;
  private GraphService graphService;
  private List<Urn> formAssets;

  /** Per asset, what its forms write throws instead of writing. */
  private Map<Urn, RuntimeException> failures;

  /** Assets whose forms write the entity service drops: it returns null and writes nothing. */
  private Set<Urn> dropped;

  /**
   * Per asset, how many of its next forms writes find its forms edited right before them, so the
   * write is rejected as a version mismatch.
   */
  private Map<Urn, Integer> movesLeft;

  /** Per asset, the forms writes tried. */
  private Map<Urn, Integer> formsWrites;

  /** Number of the next edit {@link #editForms} makes. */
  private int edits;

  @Nullable private Urn beforeAsset;
  @Nullable private Runnable beforeWrite;
  @Nullable private Urn afterAsset;
  @Nullable private Runnable afterWrite;

  @BeforeMethod
  public void setup(Method method) {
    openStore(getClass().getSimpleName() + method.getName());
    formAssets = List.of();
    failures = new HashMap<>();
    dropped = new HashSet<>();
    movesLeft = new HashMap<>();
    formsWrites = new HashMap<>();
    edits = 0;
    beforeAsset = null;
    beforeWrite = null;
    afterAsset = null;
    afterWrite = null;
    searchService = mock(EntitySearchService.class);
    graphService = mock(GraphService.class);
    // The form-deletion scroll returns formAssets on one page; files and subscriptions none.
    doAnswer(
            invocation -> {
              final List<String> entityNames = invocation.getArgument(1);
              return entityNames.contains("dataset") ? page(formAssets) : page(List.of());
            })
        .when(searchService)
        .structuredScroll(any(), any(), any(), any(), any(), any(), any(), any());
    // The overloads that read the graph referrers themselves find none.
    when(graphService.scrollRelatedEntities(
            any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any(),
            any()))
        .thenReturn(
            RelatedEntitiesScrollResult.builder()
                .numResults(0)
                .pageSize(0)
                .scrollId(null)
                .entities(List.of())
                .build());
  }

  @AfterMethod
  public void tearDown() {
    EbeanTestUtils.shutdownDatabaseFromAspectDao(aspectDao);
  }

  @Test
  public void metadataTestHitDoesNotAbortFormCleanup() {
    // Regression: the form's test entity, which has no forms aspect, aborts the pass.
    putKey(FORM_TEST);
    assign(D1, FORM);
    formAssets = List.of(FORM_TEST, D1);

    service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true);

    assertFalse(hasForm(D1, FORM));
    assertFalse(store.exists(opContext, FORM_TEST, true));
  }

  @Test
  public void liveFormIsStillRemovedWhenNotAfterKeyDelete() {
    // Regression: the recreate check runs before the key delete and keeps a live form on D1.
    putKey(FORM);
    assign(D1, FORM);
    formAssets = List.of(D1);

    service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), false);

    assertFalse(hasForm(D1, FORM));
  }

  @Test
  public void recreatedFormKeepsAssignmentsOnSamePage() {
    // Regression: the exists read is made once per pass, so a form recreated mid-page loses D2.
    assign(D1, FORM);
    putKey(D2);
    formAssets = List.of(D1, D2);
    afterAsset = D1;
    afterWrite =
        () -> {
          putKey(FORM);
          assign(D2, FORM);
        };

    service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true);

    assertFalse(hasForm(D1, FORM));
    assertTrue(hasForm(D2, FORM));
  }

  @Test
  public void conflictRetryKeepsAssignmentOfRecreatedForm() {
    // Regression: the recreate check runs only before an asset's first write, so when the form is
    // recreated and assigned to D1 between its read and its write, the retry after the version
    // conflict strips the new assignment.
    assign(D1, FORM);
    formAssets = List.of(D1);
    beforeAsset = D1;
    beforeWrite =
        () -> {
          putKey(FORM);
          write(
              D1,
              "forms",
              new Forms()
                  .setIncompleteForms(new FormAssociationArray())
                  .setCompletedForms(
                      new FormAssociationArray(List.of(new FormAssociation().setUrn(FORM)))));
        };

    service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true);

    assertTrue(hasForm(D1, FORM));
  }

  @Test
  public void recreatedFormCheckReadsPrimary() {
    // Regression: the "form exists again" read goes to a replica that has not seen the key delete,
    // so every asset is kept and the pass reports success.
    assign(D1, FORM);
    formAssets = List.of(D1);
    service(laggingReplica())
        .deleteReferencesTo(
            opContext.withReadPreference(ReadPreference.READ), FORM, List.of(), true);

    assertFalse(hasForm(D1, FORM));
  }

  @Test
  public void overloadWithoutKeyStateReadsKeyAbsenceAtEntry() {
    // Regression: an overload that fixes afterKeyDelete either keeps a live form's assignment or
    // removes a recreated form's new one; read from a replica that has not seen the key delete,
    // the entry read takes the form for live and strips the recreated form's new assignment.
    final OperationContext replicaContext = opContext.withReadPreference(ReadPreference.READ);
    putKey(FORM);
    assign(D1, FORM);
    formAssets = List.of(D1);
    service(laggingReplica()).deleteReferencesTo(replicaContext, FORM, false);
    assertFalse(hasForm(D1, FORM));

    store.deleteUrn(opContext, FORM);
    assign(D2, FORM);
    putKey(D3);
    formAssets = List.of(D2, D3);
    afterAsset = D2;
    afterWrite =
        () -> {
          putKey(FORM);
          assign(D3, FORM);
        };
    service(laggingReplica()).deleteReferencesTo(replicaContext, FORM, false);

    assertFalse(hasForm(D2, FORM));
    assertTrue(hasForm(D3, FORM));
  }

  @Test
  public void cleanupOfAnotherEntityTypeTakesNoEntryRead() {
    // Regression: every reference cleanup, not only a form's, pays an extra key read on entry.
    final EntityServiceImpl entityService = scripted();

    service(entityService).deleteReferencesTo(opContext, D1, false);

    verify(entityService, never())
        .exists(any(OperationContext.class), any(Urn.class), anyBoolean());
  }

  @Test
  public void oneRejectedAssetFailsPassOnceAfterCleaningRest() {
    // Regression: a rejected asset is logged and the pass reports success with the form left on it.
    assign(D1, FORM);
    assign(D2, FORM);
    assign(D3, FORM);
    formAssets = List.of(D1, D2, D3);
    failures.put(D2, rejection(D2, ValidationSubType.VALIDATION));

    final ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () -> service(scripted()).deleteReferencesTo(opContext, FORM, null, true));

    final ValidationExceptionCollection collection = thrown.getValidationExceptionCollection();
    assertNotNull(collection);
    assertEquals(collection.getSubTypes(), Set.of(ValidationSubType.VALIDATION));
    assertTrue(collection.containsKey(Pair.of(D2, "forms")));
    assertFalse(hasForm(D1, FORM));
    assertTrue(hasForm(D2, FORM));
    assertFalse(hasForm(D3, FORM));
    // The graph phase ran before the call failed.
    verify(graphService, atLeastOnce())
        .scrollRelatedEntities(
            any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any(),
            any());
  }

  @Test
  public void droppedWriteFailsPassOnceAfterCleaningRest() {
    // Regression: a forms write dropped without an exception (ingest returns null, nothing stored)
    // is only reported as a failed write, and the pass reports success with the form left on it.
    assign(D1, FORM);
    assign(D2, FORM);
    assign(D3, FORM);
    formAssets = List.of(D1, D2, D3);
    dropped.add(D2);

    final ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () -> service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true));

    final ValidationExceptionCollection collection = thrown.getValidationExceptionCollection();
    assertNotNull(collection);
    assertEquals(collection.getSubTypes(), Set.of(ValidationSubType.VALIDATION));
    assertTrue(collection.containsKey(Pair.of(D2, "forms")));
    assertFalse(hasForm(D1, FORM));
    assertTrue(hasForm(D2, FORM));
    assertFalse(hasForm(D3, FORM));
  }

  /** A rejection subtype that ends the pass, or null for a failure that is not a rejection. */
  @DataProvider
  public Object[][] passEndingFailures() {
    return new Object[][] {{ValidationSubType.AUTHORIZATION}, {null}};
  }

  @Test(dataProvider = "passEndingFailures")
  public void passEndingFailureEndsPassAtOnce(@Nullable final ValidationSubType subType) {
    // Regression: a missing privilege or a transient failure of the forms write is caught per
    // asset and the pass reports success; and a rejection that ends the pass is thrown as is,
    // naming the asset to a caller that may not be allowed to see it.
    assign(D1, FORM);
    assign(D2, FORM);
    assign(D3, FORM);
    formAssets = List.of(D1, D2, D3);
    final RuntimeException expected =
        subType == null ? new RuntimeException("database unavailable") : rejection(D2, subType);
    failures.put(D2, expected);

    final RuntimeException thrown =
        expectThrows(
            RuntimeException.class,
            () -> service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true));

    if (subType == null) {
      assertSame(thrown, expected);
    } else {
      assertTrue(thrown instanceof ValidationException);
      final ValidationExceptionCollection collection =
          ((ValidationException) thrown).getValidationExceptionCollection();
      assertNotNull(collection);
      assertEquals(collection.getSubTypes(), Set.of(subType));
      assertFalse(thrown.getMessage().contains(D2.toString()));
      assertTrue(thrown.getMessage().contains(FORM.toString()));
    }
    assertFalse(hasForm(D1, FORM));
    assertTrue(hasForm(D3, FORM));
  }

  @Test
  public void failedPreconditionIsCountedAndPassGoesOn() {
    // Regression: a failed precondition on one asset ends the pass at once with a 412, so the
    // assets after it keep the deleted form.
    assign(D1, FORM);
    assign(D2, FORM);
    assign(D3, FORM);
    formAssets = List.of(D1, D2, D3);
    failures.put(D2, rejection(D2, ValidationSubType.PRECONDITION));

    final ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () -> service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true));

    final ValidationExceptionCollection collection = thrown.getValidationExceptionCollection();
    assertNotNull(collection);
    assertEquals(collection.getSubTypes(), Set.of(ValidationSubType.VALIDATION));
    assertTrue(collection.containsKey(Pair.of(D2, "forms")));
    assertFalse(hasForm(D1, FORM));
    assertTrue(hasForm(D2, FORM));
    assertFalse(hasForm(D3, FORM));
  }

  @Test
  public void retryExhaustionFailsThePass() {
    // Regression: an asset whose forms change before every write, in the first round and in the
    // end-of-pass round, is counted as rejected after one round only, or not at all.
    assign(D1, FORM);
    assign(D2, FORM);
    assign(D3, FORM);
    formAssets = List.of(D1, D2, D3);
    movesLeft.put(D2, Integer.MAX_VALUE);

    final ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () -> service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true));

    final ValidationExceptionCollection collection = thrown.getValidationExceptionCollection();
    assertNotNull(collection);
    assertEquals(collection.getSubTypes(), Set.of(ValidationSubType.VALIDATION));
    assertTrue(collection.containsKey(Pair.of(D2, "forms")));
    // The write limit (3) in the first round, and again in the end-of-pass round.
    assertEquals(formsWrites.get(D2), Integer.valueOf(6));
    assertFalse(hasForm(D1, FORM));
    assertTrue(hasForm(D2, FORM));
    assertFalse(hasForm(D3, FORM));
  }

  @Test
  public void retryExhaustionRetriedAtEndOfPass() {
    // Regression: an asset whose forms kept changing until the write limit (3) ran out fails the
    // pass with the same permanent 422 as a validator rejection, though a later try succeeds.
    assign(D1, FORM);
    assign(D2, FORM);
    formAssets = List.of(D1, D2);
    movesLeft.put(D2, 3);

    service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true);

    assertFalse(hasForm(D1, FORM));
    assertFalse(hasForm(D2, FORM));
  }

  @Test
  public void recreatedFormStopsTheSearch() {
    // Regression: once the form is recreated every remaining asset is kept, yet the search is
    // scrolled to its end and the form's existence read again for every asset.
    assign(D1, FORM);
    assign(D2, FORM);
    putKey(FORM);
    doAnswer(
            invocation -> {
              final List<String> entityNames = invocation.getArgument(1);
              if (!entityNames.contains("dataset")) {
                return page(List.of());
              }
              final String scrollId = invocation.getArgument(5);
              return scrollId == null ? page(List.of(D1)).setScrollId("next") : page(List.of(D2));
            })
        .when(searchService)
        .structuredScroll(any(), any(), any(), any(), any(), any(), any(), any());

    service(scripted()).deleteReferencesTo(opContext, FORM, List.of(), true);

    verify(searchService, times(1))
        .structuredScroll(
            any(),
            argThat((List<String> entityNames) -> entityNames.contains("dataset")),
            any(),
            any(),
            any(),
            any(),
            any(),
            any());
    assertTrue(hasForm(D1, FORM));
    assertTrue(hasForm(D2, FORM));
  }

  @Test
  public void recreateBetweenCheckAndReadKeepsAssignment() {
    // Regression: the recreate check runs before the asset's forms are read, so when the form is
    // recreated and assigned to D1 between that check and the read, the read already holds the new
    // assignment at the version the write expects, and the write strips it.
    assign(D1, FORM);
    formAssets = List.of(D1);
    final EntityServiceImpl entityService = scripted();
    final AtomicBoolean checked = new AtomicBoolean();
    doAnswer(
            invocation -> {
              if (FORM.equals(invocation.getArgument(1)) && !checked.getAndSet(true)) {
                putKey(FORM);
                write(
                    D1,
                    "forms",
                    new Forms()
                        .setIncompleteForms(new FormAssociationArray())
                        .setCompletedForms(
                            new FormAssociationArray(List.of(new FormAssociation().setUrn(FORM)))));
                return false;
              }
              return invocation.callRealMethod();
            })
        .when(entityService)
        .exists(any(OperationContext.class), any(Urn.class), anyBoolean());

    service(entityService).deleteReferencesTo(opContext, FORM, List.of(), true);

    assertTrue(hasForm(D1, FORM));
  }

  private DeleteEntityService service(@Nonnull EntityService<?> entityService) {
    return DeleteEntityService.builder()
        .entityService(entityService)
        .graphService(graphService)
        .searchService(searchService)
        .conditionalReferenceWrites(true)
        .formReferenceRejections(new ValidationFormReferenceRejections())
        .build();
  }

  /**
   * The store's entity service, except that a forms write to an asset in {@link #failures} throws,
   * one to an asset in {@link #dropped} returns null without writing, one to an asset with {@link
   * #movesLeft} finds its forms edited and is rejected as a version mismatch, every forms write is
   * counted in {@link #formsWrites}, and {@link #afterWrite} runs right after the forms write to
   * {@link #afterAsset}. {@link #beforeWrite} runs once, right before the first forms write to
   * {@link #beforeAsset}; that write is then rejected if the forms it read moved on, as the
   * conditional write check would, which this store does not run.
   */
  private EntityServiceImpl scripted() {
    final EntityServiceImpl scripted = spy(store);
    doAnswer(
            invocation -> {
              final MetadataChangeProposal proposal = invocation.getArgument(1);
              final boolean formsWrite = "forms".equals(proposal.getAspectName());
              final Urn asset = proposal.getEntityUrn();
              if (formsWrite) {
                formsWrites.merge(asset, 1, Integer::sum);
              }
              if (formsWrite && movesLeft.getOrDefault(asset, 0) > 0) {
                movesLeft.merge(asset, -1, Integer::sum);
                editForms(asset);
                // The forms read moved on, so the conditional write check rejects the write.
                throw rejection(asset, ValidationSubType.PRECONDITION);
              }
              if (formsWrite && asset.equals(beforeAsset) && beforeWrite != null) {
                final Runnable event = beforeWrite;
                beforeWrite = null;
                event.run();
                if (!atVersionRead(proposal)) {
                  throw rejection(asset, ValidationSubType.PRECONDITION);
                }
              }
              if (formsWrite && failures.containsKey(asset)) {
                throw failures.get(asset);
              }
              if (formsWrite && dropped.contains(asset)) {
                return null;
              }
              final Object result = invocation.callRealMethod();
              if (formsWrite && asset.equals(afterAsset)) {
                afterWrite.run();
              }
              return result;
            })
        .when(scripted)
        .ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean());
    return scripted;
  }

  /**
   * {@link #scripted()}, read like a replica that has not seen the key delete of {@link #FORM}: any
   * read other than from primary storage finds it.
   */
  private EntityServiceImpl laggingReplica() {
    final EntityServiceImpl laggingReplica = scripted();
    doAnswer(
            invocation -> {
              final OperationContext context = invocation.getArgument(0);
              final boolean replicaRead =
                  context.getPrimaryStorageContext().getReadPreference() != ReadPreference.PRIMARY;
              return (replicaRead && FORM.equals(invocation.getArgument(1)))
                  || (boolean) invocation.callRealMethod();
            })
        .when(laggingReplica)
        .exists(any(OperationContext.class), any(Urn.class), anyBoolean());
    return laggingReplica;
  }

  /** Whether the stored aspect is still at the version the proposal's If-Version-Match names. */
  private boolean atVersionRead(@Nonnull MetadataChangeProposal proposal) throws Exception {
    final EnvelopedAspect stored =
        store.getLatestEnvelopedAspect(
            opContext, proposal.getEntityType(), proposal.getEntityUrn(), proposal.getAspectName());
    if (stored == null) {
      return false;
    }
    final String readVersion =
        proposal.getHeaders().get(ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH);
    return Long.parseLong(readVersion) == ConditionalWriteValidator.resolveAspectVersion(stored);
  }

  /** What the entity service throws when a write of {@code asset}'s forms is rejected. */
  private static ValidationException rejection(
      @Nonnull Urn asset, @Nonnull ValidationSubType subType) {
    final BatchItem item = mock(BatchItem.class);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getUrn()).thenReturn(asset);
    when(item.getAspectName()).thenReturn("forms");
    final AspectValidationException exception =
        switch (subType) {
          case PRECONDITION ->
              AspectValidationException.forPrecondition(item, "version mismatch on " + asset);
          case AUTHORIZATION ->
              AspectValidationException.forAuth(item, "not authorized to change " + asset);
          default -> AspectValidationException.forItem(item, "rejected by a validator: " + asset);
        };
    final ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(exception);
    return new ValidationException(collection);
  }

  private static ScrollResult page(@Nonnull List<Urn> assets) {
    return new ScrollResult()
        .setEntities(
            new SearchEntityArray(
                assets.stream()
                    .map(asset -> new SearchEntity().setEntity(asset))
                    .collect(Collectors.toList())))
        .setNumEntities(assets.size());
  }

  /** An entity service on an in-memory H2 store, with the default registry and no plugins. */
  private void openStore(@Nonnull String name) {
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(EbeanTestUtils.createTestServer(name)),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            false);
    aspectDao.setWritable(true);
    store =
        new EntityServiceImpl(
            aspectDao,
            mock(EventProducer.class),
            new PreProcessHooks(),
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false),
            null);
    store.setUpdateIndicesService(mock(UpdateIndicesService.class));
    final EntityRegistry registry = TestOperationContexts.defaultEntityRegistry();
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
                            .entityService(store)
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

  /** Writes the key aspect of {@code urn}, so the entity exists. */
  private void putKey(@Nonnull Urn urn) {
    final AspectSpec keyAspectSpec =
        opContext.getEntityRegistry().getEntitySpec(urn.getEntityType()).getKeyAspectSpec();
    write(urn, keyAspectSpec.getName(), EntityKeyUtils.convertUrnToEntityKey(urn, keyAspectSpec));
  }

  /** Creates {@code asset} with {@code form} as its only, incomplete, form. */
  private void assign(@Nonnull Urn asset, @Nonnull Urn form) {
    putKey(asset);
    write(
        asset,
        "forms",
        new Forms()
            .setIncompleteForms(
                new FormAssociationArray(List.of(new FormAssociation().setUrn(form))))
            .setCompletedForms(new FormAssociationArray()));
  }

  /** Edits {@code asset}'s forms, keeping {@link #FORM} on it, so their version moves on. */
  private void editForms(@Nonnull Urn asset) {
    write(
        asset,
        "forms",
        new Forms()
            .setIncompleteForms(
                new FormAssociationArray(List.of(new FormAssociation().setUrn(FORM))))
            .setCompletedForms(
                new FormAssociationArray(
                    List.of(
                        new FormAssociation()
                            .setUrn(UrnUtils.getUrn("urn:li:form:edit" + edits++))))));
  }

  private boolean hasForm(@Nonnull Urn asset, @Nonnull Urn form) {
    final RecordTemplate stored = store.getLatestAspect(opContext, asset, "forms");
    if (stored == null) {
      return false;
    }
    final Forms forms = new Forms(stored.data());
    return forms.getIncompleteForms().stream().anyMatch(a -> form.equals(a.getUrn()))
        || forms.getCompletedForms().stream().anyMatch(a -> form.equals(a.getUrn()))
        || forms.getVerifications().stream().anyMatch(v -> form.equals(v.getForm()));
  }

  private void write(@Nonnull Urn urn, @Nonnull String aspectName, @Nonnull RecordTemplate aspect) {
    store.ingestAspects(
        opContext,
        urn,
        List.of(Pair.of(aspectName, aspect)),
        AUDIT_STAMP,
        SystemMetadataUtils.createDefaultSystemMetadata());
  }
}
