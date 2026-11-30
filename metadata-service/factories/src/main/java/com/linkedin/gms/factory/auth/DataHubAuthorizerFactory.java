package com.linkedin.gms.factory.auth;

import com.datahub.authentication.group.GroupService;
import com.datahub.authorization.DataHubAuthorizer;
import com.datahub.authorization.SearchPolicyLoader;
import com.linkedin.entity.client.SystemEntityClient;
import io.datahubproject.metadata.context.OperationContext;
import java.time.Duration;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;

@Slf4j
@Configuration
public class DataHubAuthorizerFactory {

  @Value("${authorization.defaultAuthorizer.cacheRefreshIntervalSecs}")
  private Integer policyCacheRefreshIntervalSeconds;

  @Value("${authorization.defaultAuthorizer.cachePolicyFetchSize}")
  private Integer policyCacheFetchSize;

  @Value("${authorization.defaultAuthorizer.enabled:true}")
  private Boolean policiesEnabled;

  @Value("${authorization.defaultAuthorizer.immediateUpdate.enabled:false}")
  private Boolean immediateUpdateEnabled;

  @Value("${authorization.defaultAuthorizer.immediateUpdate.recentChangeWindowSeconds:600}")
  private Long recentChangeWindowSeconds;

  // close() stops the load thread and the timers, so a startup load that is still running or
  // retrying does not outlive the application context.
  @Bean(name = "dataHubAuthorizer", destroyMethod = "close")
  @Scope("singleton")
  @Nonnull
  protected DataHubAuthorizer dataHubAuthorizer(
      @Qualifier("systemOperationContext") final OperationContext systemOpContext,
      final SystemEntityClient systemEntityClient,
      @Qualifier("groupService") final GroupService groupService) {

    final DataHubAuthorizer.AuthorizationMode mode =
        policiesEnabled
            ? DataHubAuthorizer.AuthorizationMode.DEFAULT
            : DataHubAuthorizer.AuthorizationMode.ALLOW_ALL;

    final DataHubAuthorizer authorizer =
        new DataHubAuthorizer(
            systemOpContext,
            systemEntityClient,
            groupService,
            10,
            policyCacheRefreshIntervalSeconds,
            mode,
            policyCacheFetchSize,
            Boolean.TRUE.equals(immediateUpdateEnabled)
                ? new SearchPolicyLoader(systemOpContext, systemEntityClient, policyCacheFetchSize)
                : null);

    if (authorizer.isImmediateUpdateEnabled()) {
      authorizer.setRecentChangeWindow(Duration.ofSeconds(recentChangeWindowSeconds));
      // Not waited for: the cache is empty (deny by default) until this load succeeds.
      authorizer.startInitialLoad();
    } else {
      log.info("policy cache immediate updates off; refreshing from search on the timer");
    }
    return authorizer;
  }
}
