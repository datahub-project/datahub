package com.linkedin.metadata.entity;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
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
import com.linkedin.metadata.AspectGenerationUtils;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Form reference cleanup with conditional reference writes on, against a real store: search only
 * names the assets, and the forms writes go through {@link EntityServiceFormReferenceWriter}.
 */
public class DeleteEntityServiceFormCleanupTest {

  private static final Urn FORM = UrnUtils.getUrn("urn:li:form:f1");
  private static final Urn FORM_TEST = UrnUtils.getUrn("urn:li:test:f1Assignment");
  private static final Urn D1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d1,PROD)");
  private static final Urn D2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d2,PROD)");
  private static final Urn D3 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d3,PROD)");

  private RealStore store;
  private EntitySearchService searchService;
  private GraphService graphService;
  private List<Urn> formAssets;

  @BeforeMethod
  public void setup(Method method) {
    store = RealStore.open(getClass().getSimpleName() + method.getName());
    formAssets = List.of();
    searchService = mock(EntitySearchService.class);
    graphService = mock(GraphService.class);
    // The form-deletion scroll returns formAssets on one page; files none.
    doAnswer(
            invocation -> {
              final List<String> entityNames = invocation.getArgument(1);
              return entityNames.contains("dataset") ? page(formAssets) : page(List.of());
            })
        .when(searchService)
        .structuredScroll(any(), any(), any(), any(), any(), any(), any(), any());
  }

  @AfterMethod
  public void tearDown() {
    store.close();
  }

  @Test
  public void metadataTestHitDoesNotAbortFormCleanup() {
    // Regression: a forms patch on the form's test entity fails validation and aborts the pass.
    store.putKey(FORM_TEST);
    store.assign(D1, FORM);
    formAssets = List.of(FORM_TEST, D1);

    service(new ScriptedWriter(store.writer()))
        .deleteReferencesTo(store.opContext, FORM, List.of(), true);

    assertFalse(store.hasForm(D1, FORM));
    assertFalse(store.exists(FORM_TEST));
  }

  @Test
  public void referencesFirstRouteStillRemovesLiveForm() {
    // Regression: the recreate gate runs before the key delete and keeps a live form's assignment.
    store.putKey(FORM);
    store.assign(D1, FORM);
    formAssets = List.of(D1);

    service(new ScriptedWriter(store.writer()))
        .deleteReferencesTo(store.opContext, FORM, List.of(), false);

    assertFalse(store.hasForm(D1, FORM));
  }

  @Test
  public void recreatedFormKeepsAssignmentsOnSamePage() {
    // Regression: the exists read is made once per pass, so a form recreated mid-page loses D2.
    store.assign(D1, FORM);
    store.putKey(D2);
    formAssets = List.of(D1, D2);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());
    writer.afterAsset = D1;
    writer.afterWrite =
        () -> {
          store.putKey(FORM);
          store.assign(D2, FORM);
        };

    service(writer).deleteReferencesTo(store.opContext, FORM, List.of(), true);

    assertFalse(store.hasForm(D1, FORM));
    assertTrue(store.hasForm(D2, FORM));
  }

  @Test
  public void recreatedFormKeepsAssignmentTest() {
    // Regression: the gate covers only the forms patch, so the recreated form loses its test.
    store.assign(D1, FORM);
    store.putKey(FORM_TEST);
    formAssets = List.of(D1, FORM_TEST);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());
    writer.afterAsset = D1;
    writer.afterWrite = () -> store.putKey(FORM);

    service(writer).deleteReferencesTo(store.opContext, FORM, List.of(), true);

    assertFalse(store.hasForm(D1, FORM));
    assertTrue(store.exists(FORM_TEST));
  }

  @Test
  public void recreatedFormCheckReadsPrimary() {
    // Regression: the "form exists again" read goes to a replica that has not seen the key delete,
    // so every asset is kept and the pass reports success.
    store.assign(D1, FORM);
    formAssets = List.of(D1);
    final EntityServiceImpl laggingReplica = spy(store.entityService);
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

    service(laggingReplica, new ScriptedWriter(store.writer()))
        .deleteReferencesTo(
            store.opContext.withReadPreference(ReadPreference.READ), FORM, List.of(), true);

    assertFalse(store.hasForm(D1, FORM));
  }

  @Test
  public void recreatedFormStopsTheSearch() {
    // Regression: after the form is found recreated, the search goes on to the next page and every
    // remaining asset takes another primary read, only to be kept.
    store.putKey(FORM);
    store.assign(D1, FORM);
    store.assign(D2, FORM);
    store.assign(D3, FORM);
    final String secondPage = "secondPage";
    doAnswer(
            invocation -> {
              final List<String> entityNames = invocation.getArgument(1);
              if (!entityNames.contains("dataset")) {
                return page(List.of());
              }
              return secondPage.equals(invocation.getArgument(5))
                  ? page(List.of(D3))
                  : page(List.of(D1, D2)).setScrollId(secondPage);
            })
        .when(searchService)
        .structuredScroll(any(), any(), any(), any(), any(), any(), any(), any());
    final EntityServiceImpl entityService = spy(store.entityService);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());

    service(entityService, writer).deleteReferencesTo(store.opContext, FORM, List.of(), true);

    verify(searchService, never())
        .structuredScroll(any(), any(), any(), any(), any(), eq(secondPage), any(), any());
    verify(entityService, times(1)).exists(any(OperationContext.class), eq(FORM), anyBoolean());
    assertTrue(writer.outcomes.isEmpty());
    assertTrue(store.hasForm(D3, FORM));
  }

  @Test
  public void oldOverloadReadsKeyAbsenceAtEntry() {
    // Regression: the old overload fixes afterKeyDelete, so it either keeps a live form's
    // assignment or removes a recreated form's new one.
    // This overload reads the graph referrers itself: there are none.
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
    store.putKey(FORM);
    store.assign(D1, FORM);
    formAssets = List.of(D1);
    service(new ScriptedWriter(store.writer())).deleteReferencesTo(store.opContext, FORM, false);
    assertFalse(store.hasForm(D1, FORM));

    store.entityService.deleteUrn(store.opContext, FORM);
    store.assign(D2, FORM);
    store.putKey(D3);
    formAssets = List.of(D2, D3);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());
    writer.afterAsset = D2;
    writer.afterWrite =
        () -> {
          store.putKey(FORM);
          store.assign(D3, FORM);
        };
    service(writer).deleteReferencesTo(store.opContext, FORM, false);

    assertFalse(store.hasForm(D2, FORM));
    assertTrue(store.hasForm(D3, FORM));
  }

  @Test
  public void oldOverloadReadsKeyAbsenceAtEntryFromPrimary() {
    // Regression: the entry read goes to a replica that has not seen the key delete, takes the
    // form for live, and strips the recreated form's new assignment.
    noGraphReferrers();
    store.assign(D1, FORM);
    store.putKey(D2);
    formAssets = List.of(D1, D2);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());
    writer.afterAsset = D1;
    writer.afterWrite =
        () -> {
          store.putKey(FORM);
          store.assign(D2, FORM);
        };

    service(laggingReplica(), writer)
        .deleteReferencesTo(store.opContext.withReadPreference(ReadPreference.READ), FORM, false);

    assertFalse(store.hasForm(D1, FORM));
    assertTrue(store.hasForm(D2, FORM));
  }

  @Test
  public void cleanupOfAnotherEntityTypeTakesNoEntryRead() {
    // Regression: every reference cleanup, not only a form's, pays an extra key read on entry.
    noGraphReferrers();
    final EntityServiceImpl entityService = spy(store.entityService);

    service(entityService, new ScriptedWriter(store.writer()))
        .deleteReferencesTo(store.opContext, D1, false);

    verify(entityService, never())
        .exists(any(OperationContext.class), any(Urn.class), anyBoolean());
  }

  @Test
  public void oneRejectedAssetFailsPassOnceAfterCleaningRest() {
    // Regression: a rejected asset is logged and the pass reports success with F1 left on it.
    store.assign(D1, FORM);
    store.assign(D2, FORM);
    store.assign(D3, FORM);
    formAssets = List.of(D1, D2, D3);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());
    writer.rejectAsset = D2;

    final ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () -> service(writer).deleteReferencesTo(store.opContext, FORM, List.of(), true));

    final ValidationExceptionCollection collection = thrown.getValidationExceptionCollection();
    assertNotNull(collection);
    assertEquals(collection.getSubTypes(), Set.of(ValidationSubType.VALIDATION));
    assertTrue(collection.containsKey(Pair.of(D2, "forms")));
    assertFalse(store.hasForm(D1, FORM));
    assertTrue(store.hasForm(D2, FORM));
    assertFalse(store.hasForm(D3, FORM));
  }

  @Test
  public void transientWriteFailureEndsPassAtOnce() {
    // Regression: a transient write failure is caught per asset and the pass reports success.
    store.assign(D1, FORM);
    store.assign(D2, FORM);
    store.assign(D3, FORM);
    formAssets = List.of(D1, D2, D3);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());
    final RuntimeException transientFailure = new RuntimeException("database unavailable");
    writer.throwAsset = D2;
    writer.toThrow = transientFailure;

    final RuntimeException thrown =
        expectThrows(
            RuntimeException.class,
            () -> service(writer).deleteReferencesTo(store.opContext, FORM, List.of(), true));

    assertSame(thrown, transientFailure);
    assertTrue(store.hasForm(D3, FORM));
  }

  @Test
  public void guardedPatchDoesNotRecreateDeletedAsset() {
    // Regression: an unguarded forms patch on an asset deleted after the search recreates its key.
    store.assign(D1, FORM);
    store.entityService.deleteUrn(store.opContext, D1);
    formAssets = List.of(D1);
    final ScriptedWriter writer = new ScriptedWriter(store.writer());

    service(writer).deleteReferencesTo(store.opContext, FORM, List.of(), true);

    assertEquals(writer.outcomes.get(D1), FormReferenceWriter.Outcome.SKIPPED);
    assertFalse(store.exists(D1));
  }

  private DeleteEntityService service(@Nonnull FormReferenceWriter writer) {
    return service(store.entityService, writer);
  }

  private DeleteEntityService service(
      @Nonnull EntityService<?> entityService, @Nonnull FormReferenceWriter writer) {
    return DeleteEntityService.builder()
        .entityService(entityService)
        .graphService(graphService)
        .searchService(searchService)
        .conditionalReferenceWrites(true)
        .formReferenceWriter(writer)
        .build();
  }

  /** The overloads that read the graph referrers themselves find none. */
  private void noGraphReferrers() {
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

  /**
   * The store's entity service, read like a replica that has not seen the key delete of {@link
   * #FORM}: any read other than from primary storage finds it.
   */
  private EntityServiceImpl laggingReplica() {
    final EntityServiceImpl laggingReplica = spy(store.entityService);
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

  private static ScrollResult page(@Nonnull List<Urn> assets) {
    return new ScrollResult()
        .setEntities(
            new SearchEntityArray(
                assets.stream()
                    .map(asset -> new SearchEntity().setEntity(asset))
                    .collect(Collectors.toList())))
        .setNumEntities(assets.size());
  }

  /**
   * Delegates to a real writer, except where a test scripts an asset: a rejection, a failure, or an
   * event right after that asset's write.
   */
  static final class ScriptedWriter implements FormReferenceWriter {
    private final FormReferenceWriter delegate;
    @Nullable Urn rejectAsset;
    @Nullable Urn throwAsset;
    @Nullable RuntimeException toThrow;
    @Nullable Urn afterAsset;
    @Nullable Runnable afterWrite;
    final Map<Urn, Outcome> outcomes = new HashMap<>();

    ScriptedWriter(@Nonnull FormReferenceWriter delegate) {
      this.delegate = delegate;
    }

    @Nonnull
    @Override
    public Outcome write(
        @Nonnull OperationContext opContext,
        @Nonnull Urn deletedUrn,
        @Nonnull MetadataChangeProposal patch,
        @Nonnull AuditStamp auditStamp,
        boolean async) {
      final Urn asset = patch.getEntityUrn();
      if (asset.equals(throwAsset)) {
        throw toThrow;
      }
      final Outcome outcome;
      if (asset.equals(rejectAsset)) {
        outcome = Outcome.REJECTED;
      } else {
        outcome = delegate.write(opContext, deletedUrn, patch, auditStamp, async);
      }
      outcomes.put(asset, outcome);
      if (asset.equals(afterAsset)) {
        afterWrite.run();
      }
      return outcome;
    }

    @Nonnull
    @Override
    public RuntimeException rejected(
        @Nonnull OperationContext opContext,
        @Nonnull Urn deletedUrn,
        int rejectedCount,
        @Nonnull List<MetadataChangeProposal> sample) {
      return delegate.rejected(opContext, deletedUrn, rejectedCount, sample);
    }
  }

  /** An entity service on an in-memory H2 store, with the default registry and no plugins. */
  static final class RealStore implements AutoCloseable {
    private static final AuditStamp AUDIT_STAMP = AspectGenerationUtils.createAuditStamp();

    final EbeanAspectDao aspectDao;
    final EntityServiceImpl entityService;
    final OperationContext opContext;

    private RealStore(
        EbeanAspectDao aspectDao, EntityServiceImpl entityService, OperationContext opContext) {
      this.aspectDao = aspectDao;
      this.entityService = entityService;
      this.opContext = opContext;
    }

    static RealStore open(@Nonnull String name) {
      return open(name, TestOperationContexts.defaultEntityRegistry());
    }

    /** With {@code registry}, such as one that adds validators to the default registry. */
    static RealStore open(@Nonnull String name, @Nonnull EntityRegistry registry) {
      final EbeanAspectDao aspectDao =
          new EbeanAspectDao(
              PrimaryStorageTestUtils.ebeanResolver(EbeanTestUtils.createTestServer(name)),
              EbeanConfiguration.testDefault,
              null,
              List.of(),
              null,
              false);
      aspectDao.setWritable(true);
      final EntityServiceImpl entityService =
          new EntityServiceImpl(
              aspectDao,
              // Futures done at once, so every produce is acknowledged.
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
              null);
      return new RealStore(aspectDao, entityService, opContext);
    }

    FormReferenceWriter writer() {
      return new EntityServiceFormReferenceWriter(entityService);
    }

    /** Writes the key aspect of {@code urn}, so the entity exists. */
    void putKey(@Nonnull Urn urn) {
      final AspectSpec keyAspectSpec =
          opContext.getEntityRegistry().getEntitySpec(urn.getEntityType()).getKeyAspectSpec();
      write(urn, keyAspectSpec.getName(), EntityKeyUtils.convertUrnToEntityKey(urn, keyAspectSpec));
    }

    /** Creates {@code asset} with {@code form} as its only, incomplete, form. */
    void assign(@Nonnull Urn asset, @Nonnull Urn form) {
      putKey(asset);
      write(
          asset,
          "forms",
          new Forms()
              .setIncompleteForms(
                  new FormAssociationArray(List.of(new FormAssociation().setUrn(form))))
              .setCompletedForms(new FormAssociationArray()));
    }

    boolean hasForm(@Nonnull Urn asset, @Nonnull Urn form) {
      final RecordTemplate stored = entityService.getLatestAspect(opContext, asset, "forms");
      if (stored == null) {
        return false;
      }
      final Forms forms = new Forms(stored.data());
      return forms.getIncompleteForms().stream().anyMatch(a -> form.equals(a.getUrn()))
          || forms.getCompletedForms().stream().anyMatch(a -> form.equals(a.getUrn()))
          || forms.getVerifications().stream().anyMatch(v -> form.equals(v.getForm()));
    }

    boolean exists(@Nonnull Urn urn) {
      return entityService.exists(opContext, urn, true);
    }

    private void write(
        @Nonnull Urn urn, @Nonnull String aspectName, @Nonnull RecordTemplate aspect) {
      entityService.ingestAspects(
          opContext,
          urn,
          List.of(Pair.of(aspectName, aspect)),
          AUDIT_STAMP,
          SystemMetadataUtils.createDefaultSystemMetadata());
    }

    @Override
    public void close() {
      EbeanTestUtils.shutdownDatabaseFromAspectDao(aspectDao);
    }
  }
}
