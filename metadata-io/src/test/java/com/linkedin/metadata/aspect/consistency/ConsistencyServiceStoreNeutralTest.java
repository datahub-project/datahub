package com.linkedin.metadata.aspect.consistency;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.EntityResponse;
import com.linkedin.metadata.aspect.consistency.check.CheckBatchRequest;
import com.linkedin.metadata.aspect.consistency.check.CheckContext;
import com.linkedin.metadata.aspect.consistency.check.CheckResult;
import com.linkedin.metadata.aspect.consistency.check.ConsistencyCheck;
import com.linkedin.metadata.aspect.consistency.fix.ConsistencyFixType;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.systemmetadata.SystemMetadataScrollRequest;
import com.linkedin.metadata.systemmetadata.SystemMetadataScrollResult;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

/**
 * Consistency checks only need the {@link SystemMetadataService} interface, so they run against a
 * system metadata store that is not Elasticsearch.
 */
public class ConsistencyServiceStoreNeutralTest {

  private static final Urn URN_1 = UrnUtils.getUrn("urn:li:assertion:one");
  private static final Urn URN_2 = UrnUtils.getUrn("urn:li:assertion:two");

  @Test
  public void testBatchRunsAgainstANonElasticsearchSystemMetadataService() throws Exception {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    SystemMetadataService store = mock(SystemMetadataService.class);
    when(store.scrollRecords(any(), any()))
        .thenReturn(new SystemMetadataScrollResult(2, Set.of(URN_1, URN_2), "next-page"));
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.getEntitiesV2(any(), eq("assertion"), any(), any(), anyBoolean()))
        .thenReturn(Map.of(URN_1, new EntityResponse(), URN_2, new EntityResponse()));
    when(entityService.exists(any(), any(), isNull(), anyBoolean(), anyBoolean()))
        .thenReturn(Set.of(URN_1, URN_2));
    ConsistencyService service =
        new ConsistencyService(
            entityService,
            store,
            null,
            new ConsistencyCheckRegistry(List.of(new IssuePerEntityCheck())),
            new ConsistencyFixRegistry(List.of()));

    CheckResult result =
        service.checkBatch(
            opContext, CheckBatchRequest.builder().entityType("assertion").batchSize(25).build());

    assertEquals(
        result.getIssues().stream().map(ConsistencyIssue::getEntityUrn).collect(Collectors.toSet()),
        Set.of(URN_1, URN_2));
    assertEquals(result.getScrollId(), "next-page");

    ArgumentCaptor<SystemMetadataScrollRequest> request =
        ArgumentCaptor.forClass(SystemMetadataScrollRequest.class);
    verify(store).scrollRecords(eq(opContext), request.capture());
    assertEquals(request.getValue().entityType(), "assertion");
    assertEquals(request.getValue().aspectNames(), Set.of("assertionInfo"));
    assertEquals(request.getValue().batchSize(), 25);
  }

  /**
   * A store that keeps the interface defaults: counting soft-fails to empty, and scrolling fails on
   * the first attempt with the store's own exception instead of being retried into a generic one.
   */
  @Test
  public void testStoreWithoutScrollSupportFailsOnTheFirstAttempt() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    SystemMetadataService store = mock(SystemMetadataService.class, CALLS_REAL_METHODS);
    ConsistencyService service =
        new ConsistencyService(
            mock(EntityService.class),
            store,
            null,
            new ConsistencyCheckRegistry(List.of(new IssuePerEntityCheck())),
            new ConsistencyFixRegistry(List.of()));
    CheckBatchRequest request = CheckBatchRequest.builder().entityType("assertion").build();

    assertEquals(service.countMatching(opContext, request), Optional.empty());
    assertThrows(UnsupportedOperationException.class, () -> service.checkBatch(opContext, request));
    verify(store, times(1)).scrollRecords(any(), any());
  }

  private static class IssuePerEntityCheck implements ConsistencyCheck {
    @Override
    @Nonnull
    public String getId() {
      return "issue-per-entity";
    }

    @Override
    @Nonnull
    public String getName() {
      return "Issue per entity";
    }

    @Override
    @Nonnull
    public String getDescription() {
      return "Reports every entity it sees";
    }

    @Override
    @Nonnull
    public String getEntityType() {
      return "assertion";
    }

    @Override
    @Nonnull
    public Optional<Set<String>> getRequiredAspects() {
      return Optional.of(Set.of("assertionInfo"));
    }

    @Override
    @Nonnull
    public Set<String> getTargetAspects() {
      return Set.of("assertionInfo");
    }

    @Override
    @Nonnull
    public List<ConsistencyIssue> check(
        @Nonnull CheckContext ctx, @Nonnull Map<Urn, EntityResponse> entityResponses) {
      return entityResponses.keySet().stream()
          .map(
              urn ->
                  ConsistencyIssue.builder()
                      .entityUrn(urn)
                      .entityType("assertion")
                      .checkId(getId())
                      .fixType(ConsistencyFixType.SOFT_DELETE)
                      .description("seen")
                      .build())
          .toList();
    }
  }
}
