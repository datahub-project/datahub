package com.linkedin.gms.factory.auth;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.group.GroupService;
import com.datahub.authorization.DataHubAuthorizer;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.gms.factory.policycache.PolicyChangeBroadcast;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntityArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.mockito.stubbing.Answer;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.test.util.ReflectionTestUtils;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DataHubAuthorizerFactoryTest {

  private SystemEntityClient client;

  private static ScrollResult emptyScroll() {
    return new ScrollResult().setNumEntities(0).setEntities(new SearchEntityArray());
  }

  private DataHubAuthorizer build(boolean immediateUpdate, boolean broadcast) {
    // An empty search result, so the startup load succeeds at once.
    return build(immediateUpdate, broadcast, invocation -> emptyScroll());
  }

  private DataHubAuthorizer build(
      boolean immediateUpdate, boolean broadcast, Answer<ScrollResult> scroll) {
    DataHubAuthorizerFactory factory = new DataHubAuthorizerFactory();
    ReflectionTestUtils.setField(factory, "policyCacheRefreshIntervalSeconds", 0);
    ReflectionTestUtils.setField(factory, "policyCacheFetchSize", 1000);
    ReflectionTestUtils.setField(factory, "policiesEnabled", true);
    ReflectionTestUtils.setField(factory, "immediateUpdateEnabled", immediateUpdate);
    ReflectionTestUtils.setField(factory, "recentChangeWindowSeconds", 600L);
    client = mock(SystemEntityClient.class);
    try {
      when(client.scrollAcrossEntities(
              any(OperationContext.class), anyList(), any(), any(), any(), any(), anyList(), any()))
          .thenAnswer(scroll);
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
    return factory.dataHubAuthorizer(
        TestOperationContexts.systemContextNoSearchAuthorization(),
        client,
        mock(GroupService.class),
        // Only GMS defines this bean, when the broadcast flag is on.
        new StaticListableBeanFactory(
                broadcast ? Map.of("policyChangeBroadcast", new PolicyChangeBroadcast()) : Map.of())
            .getBeanProvider(PolicyChangeBroadcast.class));
  }

  @DataProvider
  public Object[][] flags() {
    return new Object[][] {
      {false, false, false}, {true, false, true}, {false, true, true}, {true, true, true}
    };
  }

  @Test(dataProvider = "flags")
  public void testImmediateUpdatesFollowTheFlagOrTheGmsBroadcastBean(
      boolean immediateUpdate, boolean broadcast, boolean expected) throws Exception {
    DataHubAuthorizer authorizer = build(immediateUpdate, broadcast);
    if (expected) {
      assertTrue(authorizer.isImmediateUpdateEnabled());
      assertTrue(authorizer.hasStartedInitialLoad());
      // The factory started the first load in the background; it lists policies from search.
      verify(client, timeout(10_000).atLeastOnce())
          .scrollAcrossEntities(
              any(OperationContext.class), anyList(), any(), any(), any(), any(), anyList(), any());
    } else {
      assertFalse(authorizer.isImmediateUpdateEnabled());
      assertFalse(authorizer.hasStartedInitialLoad());
      // Without immediate updates, no startup load runs (the search refresh timer is off here).
      verify(client, never())
          .scrollAcrossEntities(
              any(OperationContext.class), anyList(), any(), any(), any(), any(), anyList(), any());
    }
  }

  @Test
  public void testFactoryReturnsWhileTheFirstLoadIsStillRunning() throws Exception {
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    Answer<ScrollResult> blockingScroll =
        invocation -> {
          entered.countDown();
          // Longer than the factory wait below, so a factory that waits for the load times out.
          release.await(60, TimeUnit.SECONDS);
          return emptyScroll();
        };

    DataHubAuthorizer authorizer = null;
    try {
      // On another thread with a timeout, so a factory that waits for the load fails the test
      // instead of hanging it.
      authorizer =
          CompletableFuture.supplyAsync(() -> build(true, false, blockingScroll))
              .get(5, TimeUnit.SECONDS);
      assertTrue(entered.await(10, TimeUnit.SECONDS), "the first load did not start");
      // Loads run one at a time, so this one waits for the blocked first load.
      CompletableFuture<Void> next = authorizer.requestLoad();
      assertFalse(next.isDone());

      release.countDown();
      next.get(10, TimeUnit.SECONDS);
    } finally {
      release.countDown();
      if (authorizer != null) {
        authorizer.close();
      }
    }
  }
}
