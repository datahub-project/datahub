package io.datahubproject.openapi.delegates;

import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizerChain;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.utils.SearchOperation;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.metadata.context.usage.UsageOperation;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.datahubproject.openapi.v2.generated.controller.DatahubUsageEventsApiDelegate;
import jakarta.servlet.http.HttpServletRequest;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

public class DatahubUsageEventsImpl implements DatahubUsageEventsApiDelegate {

  static final String ELASTICSEARCH = "elasticsearch";

  @Autowired private ElasticSearchService _searchService;
  @Autowired private AuthorizerChain _authorizationChain;

  @Autowired
  @Qualifier("systemOperationContext")
  OperationContext systemOperationContext;

  @Autowired private HttpServletRequest request;

  /**
   * This endpoint forwards the request to the Elasticsearch usage event index, which another usage
   * events implementation no longer writes. Same matching as the factories' {@code
   * ConditionalOnProperty}: absent means elasticsearch, an empty value does not.
   */
  @Value("${platformAnalytics.usageEvents.impl:" + ELASTICSEARCH + "}")
  String usageEventsImplementation = ELASTICSEARCH;

  public static final String DATAHUB_USAGE_INDEX = "datahub_usage_event";

  @Override
  public ResponseEntity<String> raw(String body) {
    Authentication authentication = AuthenticationContext.getAuthentication();
    OperationContext opContext =
        OperationContext.asSession(
            systemOperationContext,
            RequestContext.builder()
                .buildOpenapi(authentication.getActor().toUrnStr(), request, "raw", List.of())
                .withUsageOperation(UsageOperation.OTHER_READ),
            _authorizationChain,
            authentication,
            true);
    checkAnalyticsAuthorized(opContext);

    if (!ELASTICSEARCH.equalsIgnoreCase(usageEventsImplementation)) {
      return ResponseEntity.status(HttpStatus.NOT_IMPLEMENTED)
          .body("Raw usage event queries require the Elasticsearch usage events implementation");
    }

    return ResponseEntity.of(
        _searchService
            .raw(opContext, DATAHUB_USAGE_INDEX, body, SearchOperation.DATAHUB_USAGE)
            .map(Objects::toString));
  }

  /**
   * This endpoint forwards a caller-supplied search request to the search engine, which is
   * considerably more powerful than viewing the analytics dashboard. It therefore requires the
   * dedicated {@code GET_ANALYTICS_PRIVILEGE} (or {@code MANAGE_SYSTEM_OPERATIONS}), not the {@code
   * VIEW_ANALYTICS} privilege that every user holds by default.
   */
  private void checkAnalyticsAuthorized(@Nonnull OperationContext opContext) {
    if (!AuthUtil.isAPIOperationsAuthorized(opContext, PoliciesConfig.GET_ANALYTICS_PRIVILEGE)) {
      throw new UnauthorizedException(
          opContext.getSessionActorContext().getActorUrn()
              + " is unauthorized to query raw analytics data. Requires "
              + PoliciesConfig.GET_ANALYTICS_PRIVILEGE.getType()
              + ".");
    }
  }
}
