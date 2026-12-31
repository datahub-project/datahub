package filters;

import com.typesafe.config.Config;
import controllers.AiServiceController;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import javax.inject.Inject;
import javax.inject.Singleton;
import org.apache.pekko.stream.Materializer;
import play.mvc.Filter;
import play.mvc.Http;
import play.mvc.Result;
import play.mvc.Results;

/**
 * Rejects an MCP request whose URL has a {@code token} query parameter with the same 400 that
 * {@link AiServiceController#proxyMcp} returns.
 *
 * <p>Runs ahead of {@link BasePathRedirectFilter}: that filter answers trailing-slash and
 * outside-the-base-path requests with a 301 whose Location (and debug log line) carries the full
 * query string, so {@code POST /mcp/?token=...} would otherwise leak the token before the
 * controller ever ran.
 */
@Singleton
public class McpTokenQueryParamFilter extends Filter {

  private static final String MCP_PATH = "/mcp";

  private final String httpContext;

  @Inject
  public McpTokenQueryParamFilter(Materializer mat, Config config) {
    super(mat);
    this.httpContext =
        ContentHashedAssetCacheFilter.normalizeContext(
            config.hasPath("play.http.context") ? config.getString("play.http.context") : "");
  }

  @Override
  public CompletionStage<Result> apply(
      Function<Http.RequestHeader, CompletionStage<Result>> next,
      Http.RequestHeader requestHeader) {
    // queryString() keys are percent-decoded, so ?%74oken= matches too.
    if (isMcpPath(requestHeader.path(), httpContext)
        && requestHeader.queryString().containsKey(AiServiceController.TOKEN_QUERY_PARAM)) {
      return CompletableFuture.completedFuture(
          Results.badRequest(AiServiceController.TOKEN_QUERY_PARAM_BODY).as(Http.MimeTypes.JSON));
    }
    return next.apply(requestHeader);
  }

  /**
   * Matches with or without the configured base path, since a request outside the base path is
   * redirected (with its query) rather than routed. The path is percent-decoded and has repeated
   * slashes and dot segments resolved first, so spellings like {@code /%6dcp} or {@code //mcp}
   * match too.
   */
  static boolean isMcpPath(final String rawPath, final String normalizedHttpContext) {
    if (rawPath == null) {
      return false;
    }
    final String path = normalizePath(rawPath);
    String routed = path;
    if (!normalizedHttpContext.isEmpty() && path.startsWith(normalizedHttpContext + "/")) {
      routed = path.substring(normalizedHttpContext.length());
    }
    return isUnder(path, MCP_PATH) || isUnder(routed, MCP_PATH);
  }

  private static boolean isUnder(final String path, final String prefix) {
    return path.equals(prefix) || path.startsWith(prefix + "/");
  }

  static String normalizePath(final String rawPath) {
    String decoded;
    try {
      // Keep "+" literal: in a path it is not an encoded space.
      decoded = URLDecoder.decode(rawPath.replace("+", "%2B"), StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      decoded = rawPath;
    }
    final Deque<String> segments = new ArrayDeque<>();
    for (String segment : decoded.split("/")) {
      if (segment.isEmpty() || segment.equals(".")) {
        continue;
      }
      if (segment.equals("..")) {
        segments.pollLast();
      } else {
        segments.addLast(segment);
      }
    }
    final String normalized = "/" + String.join("/", segments);
    // Keep a trailing slash: BasePathRedirectFilter treats it differently.
    return decoded.endsWith("/") && normalized.length() > 1 ? normalized + "/" : normalized;
  }
}
