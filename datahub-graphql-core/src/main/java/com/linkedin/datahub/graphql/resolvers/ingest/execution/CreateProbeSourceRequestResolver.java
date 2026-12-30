package com.linkedin.datahub.graphql.resolvers.ingest.execution;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.*;
import static com.linkedin.datahub.graphql.resolvers.mutate.MutationUtils.*;
import static com.linkedin.metadata.Constants.*;

import com.google.common.collect.ImmutableSet;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.CreateProbeSourceRequestInput;
import com.linkedin.datahub.graphql.types.ingestion.ExecutionRequestType;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.execution.ExecutionRequestInput;
import com.linkedin.execution.ExecutionRequestSource;
import com.linkedin.ingestion.DataHubIngestionSourceConfig;
import com.linkedin.ingestion.DataHubIngestionSourceInfo;
import com.linkedin.metadata.config.IngestionConfiguration;
import com.linkedin.metadata.ingestion.IngestionCliVersionMatrixService;
import com.linkedin.metadata.ingestion.IngestionCliVersionResolutionHelper;
import com.linkedin.metadata.ingestion.IngestionCliVersionResolutionLogger;
import com.linkedin.metadata.key.ExecutionRequestKey;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.IngestionUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

/**
 * Creates an execution request that runs one read-only {@code datahub recipe probe} command against
 * a recipe's source, for example to list the folders or topics a user can pick from. The executor
 * runs it the way it runs a test connection, see {@link CreateTestConnectionRequestResolver}.
 */
@Slf4j
public class CreateProbeSourceRequestResolver implements DataFetcher<CompletableFuture<String>> {

  private static final String PROBE_SOURCE_SOURCE_NAME = "MANUAL_PROBE_SOURCE";
  private static final String RECIPE_ARG_NAME = "recipe";
  private static final String LIMIT_ARG_NAME = "limit";
  private static final String COMMAND_ARG_NAME = "command";
  private static final String PARAMS_ARG_NAME = "params";
  private static final String VERSION_ARG_NAME = "version";
  private static final String DEFAULT_EXECUTOR_ID = "default";
  private static final int DEFAULT_LIMIT = 200;
  private static final int MIN_LIMIT = 1;
  private static final int MAX_LIMIT = 1000;
  // What a probe takes over from a source's extra args. The others configure an ingestion run.
  private static final Set<String> ENVIRONMENT_EXTRA_ARG_NAMES =
      ImmutableSet.of("extra_pip_requirements", "extra_pip_plugins", "extra_env_vars");

  private final EntityClient _entityClient;
  private final IngestionConfiguration _ingestionConfiguration;
  private final IngestionCliVersionMatrixService _versionMatrixService;

  public CreateProbeSourceRequestResolver(
      final EntityClient entityClient,
      final IngestionConfiguration ingestionConfiguration,
      final IngestionCliVersionMatrixService versionMatrixService) {
    _entityClient = entityClient;
    _ingestionConfiguration = ingestionConfiguration;
    // Always a wired Spring bean (NoOp-backed when no matrix backend is configured), never null.
    _versionMatrixService = Objects.requireNonNull(versionMatrixService);
  }

  @Override
  public CompletableFuture<String> get(final DataFetchingEnvironment environment) throws Exception {
    final QueryContext context = environment.getContext();

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          if (!AuthorizationUtils.canManageIngestion(context)) {
            throw new AuthorizationException(
                "Unauthorized to perform this action. Please contact your DataHub administrator.");
          }

          final CreateProbeSourceRequestInput input =
              bindArgument(environment.getArgument("input"), CreateProbeSourceRequestInput.class);

          // Outside the try, so that a missing source keeps its own error.
          final DataHubIngestionSourceConfig sourceConfig =
              input.getIngestionSourceUrn() != null
                  ? fetchSourceConfig(context, input.getIngestionSourceUrn())
                  : null;

          try {
            final ExecutionRequestKey key = new ExecutionRequestKey();
            final UUID uuid = UUID.randomUUID();
            key.setId(uuid.toString());
            final Urn executionRequestUrn =
                EntityKeyUtils.convertEntityKeyToUrn(key, EXECUTION_REQUEST_ENTITY_NAME);

            final ExecutionRequestInput execInput = new ExecutionRequestInput();
            execInput.setTask(ExecutionRequestType.PROBE_SOURCE_TASK_NAME);
            execInput.setSource(new ExecutionRequestSource().setType(PROBE_SOURCE_SOURCE_NAME));
            execInput.setExecutorId(resolveExecutorId(input, sourceConfig));
            execInput.setRequestedAt(System.currentTimeMillis());
            execInput.setActorUrn(UrnUtils.getUrn(context.getActorUrn()));

            final Map<String, String> arguments = new HashMap<>();
            if (sourceConfig != null && sourceConfig.hasExtraArgs()) {
              sourceConfig.getExtraArgs().entrySet().stream()
                  .filter(e -> ENVIRONMENT_EXTRA_ARG_NAMES.contains(e.getKey()))
                  .forEach(e -> arguments.put(e.getKey(), e.getValue()));
            }
            arguments.put(
                RECIPE_ARG_NAME,
                IngestionUtils.injectPipelineName(
                    input.getRecipe(), executionRequestUrn.toString()));

            final int requested = input.getLimit() != null ? input.getLimit() : DEFAULT_LIMIT;
            final int limit = Math.max(MIN_LIMIT, Math.min(MAX_LIMIT, requested));
            arguments.put(LIMIT_ARG_NAME, String.valueOf(limit));

            arguments.put(COMMAND_ARG_NAME, input.getCommand());
            if (input.getParams() != null) {
              arguments.put(PARAMS_ARG_NAME, input.getParams());
            }

            final String connectorType =
                IngestionUtils.extractSourceType(
                    context.getOperationContext().getObjectMapper(), input.getRecipe());
            // A form sends an unfilled field as a blank string.
            final String requestedVersion =
                StringUtils.isNotBlank(input.getVersion()) || sourceConfig == null
                    ? input.getVersion()
                    : sourceConfig.getVersion();
            final IngestionCliVersionResolutionHelper.Result resolution =
                IngestionCliVersionResolutionHelper.resolve(
                    requestedVersion,
                    connectorType,
                    _versionMatrixService,
                    _ingestionConfiguration.getDefaultCliVersion());
            if (resolution.getVersion() != null && !resolution.getVersion().isEmpty()) {
              arguments.put(VERSION_ARG_NAME, resolution.getVersion());
            }
            execInput.setArgs(new StringMap(arguments));
            execInput.setCliVersionAudit(resolution.getStamp());
            IngestionCliVersionResolutionLogger.log(
                log,
                IngestionCliVersionResolutionLogger.TRIGGER_PROBE_SOURCE,
                resolution,
                connectorType,
                IngestionCliVersionResolutionLogger.IDENTIFIER_EXECUTION_REQUEST,
                executionRequestUrn.toString());

            final MetadataChangeProposal proposal =
                buildMetadataChangeProposalWithKey(
                    key,
                    EXECUTION_REQUEST_ENTITY_NAME,
                    EXECUTION_REQUEST_INPUT_ASPECT_NAME,
                    execInput);
            return _entityClient.ingestProposal(context.getOperationContext(), proposal, false);
          } catch (Exception e) {
            // Not the input itself: its recipe can hold credentials.
            throw new RuntimeException(
                String.format(
                    "Failed to create new probe source request for %s", input.getCommand()),
                e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private static String resolveExecutorId(
      final CreateProbeSourceRequestInput input,
      @Nullable final DataHubIngestionSourceConfig sourceConfig) {
    // A form sends an unfilled field as a blank string.
    if (StringUtils.isNotBlank(input.getExecutorId())) {
      return input.getExecutorId().trim();
    }
    return sourceConfig != null && sourceConfig.hasExecutorId()
        ? sourceConfig.getExecutorId()
        : DEFAULT_EXECUTOR_ID;
  }

  private DataHubIngestionSourceConfig fetchSourceConfig(
      final QueryContext context, final String ingestionSourceUrn) {
    final Urn sourceUrn = UrnUtils.getUrn(ingestionSourceUrn);
    final Map<Urn, EntityResponse> response;
    try {
      response =
          _entityClient.batchGetV2(
              context.getOperationContext(),
              INGESTION_SOURCE_ENTITY_NAME,
              ImmutableSet.of(sourceUrn),
              ImmutableSet.of(INGESTION_INFO_ASPECT_NAME));
    } catch (Exception e) {
      throw new RuntimeException(
          String.format("Failed to fetch ingestion source %s", ingestionSourceUrn), e);
    }
    final EnvelopedAspect envelopedInfo =
        response.containsKey(sourceUrn)
            ? response.get(sourceUrn).getAspects().get(INGESTION_INFO_ASPECT_NAME)
            : null;
    if (envelopedInfo == null) {
      throw new DataHubGraphQLException(
          String.format("Failed to find ingestion source with urn %s", ingestionSourceUrn),
          DataHubGraphQLErrorCode.BAD_REQUEST);
    }
    return new DataHubIngestionSourceInfo(envelopedInfo.getValue().data()).getConfig();
  }
}
