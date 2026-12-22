package filters;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.typesafe.config.ConfigFactory;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.pekko.stream.Materializer;
import org.junit.jupiter.api.Test;
import play.mvc.Http;
import play.mvc.Result;
import play.mvc.Results;

class McpTokenQueryParamFilterTest {

  @Test
  void isMcpPath_matchesMcpEndpointsWithAndWithoutBasePath() {
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/mcp", ""));
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/mcp/", ""));
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/mcp/my-server/", ""));
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/datahub/mcp/", "/datahub"));
    // Outside the base path, where BasePathRedirectFilter would redirect it.
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/mcp", "/datahub"));
  }

  @Test
  void isMcpPath_matchesOtherSpellingsOfTheSamePath() {
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/%6dcp", ""));
    assertTrue(McpTokenQueryParamFilter.isMcpPath("//mcp", ""));
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/./mcp/", ""));
    assertTrue(McpTokenQueryParamFilter.isMcpPath("/api/../mcp", ""));
  }

  @Test
  void isMcpPath_ignoresOtherPaths() {
    assertFalse(McpTokenQueryParamFilter.isMcpPath("/mcpfoo", ""));
    assertFalse(McpTokenQueryParamFilter.isMcpPath("/api/mcp", ""));
    assertFalse(McpTokenQueryParamFilter.isMcpPath("/datahub/login", "/datahub"));
  }

  @Test
  void apply_rejectsTokenParamUnderBasePathWithoutCallingNext() {
    Result result =
        apply(
            "/datahub",
            "/datahub/mcp/",
            Map.of("token", new String[] {"leak-me"}),
            request -> {
              throw new AssertionError("must not reach the next filter");
            });

    assertEquals(400, result.status());
    assertEquals("application/json", result.contentType().orElse(""));
    assertFalse(result.redirectLocation().isPresent());
  }

  @Test
  void apply_rejectsTokenParamWithTheDefaultEmptyBasePath() {
    Result result =
        apply(
            "",
            "/mcp",
            Map.of("token", new String[] {"leak-me"}),
            request -> {
              throw new AssertionError("must not reach the next filter");
            });

    assertEquals(400, result.status());
  }

  @Test
  void apply_rejectsTokenParamOutsideTheBasePathWhereItWouldBeRedirected() {
    Result result =
        apply(
            "/datahub",
            "/mcp/",
            Map.of("token", new String[] {"leak-me"}),
            request -> {
              throw new AssertionError("must not reach the next filter");
            });

    assertEquals(400, result.status());
    assertFalse(result.redirectLocation().isPresent());
  }

  @Test
  void apply_passesParamsThatOnlyContainToken() {
    Result result =
        apply(
            "",
            "/mcp",
            Map.of("access_token_hint", new String[] {"x"}),
            request -> CompletableFuture.completedFuture(Results.ok()));

    assertEquals(200, result.status());
  }

  @Test
  void apply_passesTokenParamOnOtherPaths() {
    Result result =
        apply(
            "",
            "/api/graphql",
            Map.of("token", new String[] {"x"}),
            request -> CompletableFuture.completedFuture(Results.ok()));

    assertEquals(200, result.status());
  }

  private static Result apply(
      String httpContext,
      String path,
      Map<String, String[]> query,
      java.util.function.Function<Http.RequestHeader, java.util.concurrent.CompletionStage<Result>>
          next) {
    McpTokenQueryParamFilter filter =
        new McpTokenQueryParamFilter(
            mock(Materializer.class),
            ConfigFactory.parseMap(Map.of("play.http.context", httpContext)));
    Http.RequestHeader header = mock(Http.RequestHeader.class);
    when(header.path()).thenReturn(path);
    when(header.queryString()).thenReturn(query);
    return filter.apply(next, header).toCompletableFuture().join();
  }
}
