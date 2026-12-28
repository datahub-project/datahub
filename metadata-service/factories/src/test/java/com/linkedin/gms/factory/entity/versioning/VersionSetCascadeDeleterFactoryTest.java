package com.linkedin.gms.factory.entity.versioning;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.versioning.VersionSetCascadeDeleter;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.service.HardDeleteDispatcher;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.wiring.WiringCoverage;
import java.util.Map;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.testng.annotations.Test;

/** The cascade bean offers its delete through the one hard delete service, which knows of jobs. */
public class VersionSetCascadeDeleterFactoryTest {
  private static final Urn SET = UrnUtils.getUrn("urn:li:versionSet:(wired,dataset)");
  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,wired,PROD)");

  @Test
  @SuppressWarnings("unchecked")
  public void theCascadeIsOfferedThroughTheHardDeleteService() {
    final EntityService<?> entityService = mock(EntityService.class);
    when(entityService.exists(any(OperationContext.class), eq(SET), eq(true))).thenReturn(true);
    final HardDeleteService hardDeleteService = mock(HardDeleteService.class);
    when(hardDeleteService.offerVersionSet(any(), eq(SET), any(), anyBoolean()))
        .thenReturn(HardDeleteDispatcher.Outcome.QUEUED);
    final OperationContext system = systemContextWith(new VersionSetProperties().setHead(HEAD));

    try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
      WiringCoverage.attach(context);
      context.registerBean("entityService", EntityService.class, () -> entityService);
      context.registerBean("graphService", GraphService.class, () -> mock(GraphService.class));
      context.registerBean("hardDeleteService", HardDeleteService.class, () -> hardDeleteService);
      context.registerBean("systemOperationContext", OperationContext.class, () -> system);
      context.register(VersionSetCascadeDeleterFactory.class);
      context.refresh();

      assertTrue(
          context
              .getBean(VersionSetCascadeDeleter.class)
              .delete(system, SET, false, HEAD)
              .queued());
    }

    verify(hardDeleteService).offerVersionSet(any(), eq(SET), eq(HEAD), eq(false));
    verify(entityService, never()).deleteUrn(any(), any(Urn.class));
  }

  private static OperationContext systemContextWith(RecordTemplate setProperties) {
    final Map<String, Aspect> stored =
        Map.of(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME, new Aspect(setProperties.data()));
    final AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(retriever.getLatestAspectObjects(any(), any(), any())).thenReturn(Map.of(SET, stored));
    when(retriever.getLatestAspectObject(any(), eq(SET), any()))
        .thenReturn(stored.get(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME));
    final OperationContext base = TestOperationContexts.systemContextNoSearchAuthorization();
    return base.toBuilder()
        .retrieverContext(
            RetrieverContext.builder()
                .aspectRetriever(retriever)
                .cachingAspectRetriever(mock(CachingAspectRetriever.class))
                .graphRetriever(GraphRetriever.EMPTY)
                .searchRetriever(SearchRetriever.EMPTY)
                .build())
        .build(base.getSessionActorContext(), false);
  }
}
