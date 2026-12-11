package com.linkedin.datahub.graphql.resolvers.query;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.*;

import com.datahub.authentication.Authentication;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.QueryEntity;
import com.linkedin.datahub.graphql.generated.UpdateQueryInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.types.query.QueryMapper;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.service.QueryService;
import com.linkedin.query.QueryLanguage;
import com.linkedin.query.QueryStatement;
import com.linkedin.query.QuerySubject;
import com.linkedin.query.QuerySubjects;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@RequiredArgsConstructor
public class UpdateQueryResolver implements DataFetcher<CompletableFuture<QueryEntity>> {

  private final QueryService _queryService;

  @Override
  public CompletableFuture<QueryEntity> get(final DataFetchingEnvironment environment)
      throws Exception {

    final QueryContext context = environment.getContext();
    final UpdateQueryInput input =
        bindArgument(environment.getArgument("input"), UpdateQueryInput.class);
    final Urn queryUrn = UrnUtils.getUrn(environment.getArgument("urn"));
    final Authentication authentication = context.getAuthentication();

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          final QuerySubjects existingSubjects =
              _queryService.getQuerySubjects(context.getOperationContext(), queryUrn);

          if (existingSubjects == null) {
            // No Query Found
            throw new DataHubGraphQLException(
                String.format("Failed to find query with urn %s", queryUrn),
                DataHubGraphQLErrorCode.NOT_FOUND);
          }

          final List<Urn> subjectUrns =
              existingSubjects.getSubjects().stream()
                  .map(QuerySubject::getEntity)
                  .collect(Collectors.toList());
          final List<Urn> newSubjectUrns =
              input.getSubjects() != null
                  ? input.getSubjects().stream()
                      .map(sub -> UrnUtils.getUrn(sub.getDatasetUrn()))
                      .collect(Collectors.toList())
                  : null;

          if (!AuthorizationUtils.canUpdateQuery(queryUrn, subjectUrns, newSubjectUrns, context)) {
            throw new AuthorizationException(
                "Unauthorized to update Query. Please contact your DataHub administrator if this needs corrective action.");
          }

          try {
            final WrittenEntity written =
                _queryService.updateQuery(
                    context.getOperationContext(),
                    queryUrn,
                    input.getProperties() != null ? input.getProperties().getName() : null,
                    input.getProperties() != null ? input.getProperties().getDescription() : null,
                    input.getProperties() != null && input.getProperties().getStatement() != null
                        ? new QueryStatement()
                            .setValue(input.getProperties().getStatement().getValue())
                            .setLanguage(
                                QueryLanguage.valueOf(
                                    input.getProperties().getStatement().getLanguage().toString()))
                        : null,
                    input.getSubjects() != null
                        ? input.getSubjects().stream()
                            .map(
                                sub ->
                                    new QuerySubject()
                                        .setEntity(UrnUtils.getUrn(sub.getDatasetUrn())))
                            .collect(Collectors.toList())
                        : null,
                    System.currentTimeMillis());
            return QueryMapper.map(
                context,
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    written,
                    QueryMapper.REQUIRED_ASPECTS,
                    QueryMapper.REQUIRED_ASPECTS,
                    _queryService::getQueryEntityResponse));
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to update Query from input %s", input), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }
}
