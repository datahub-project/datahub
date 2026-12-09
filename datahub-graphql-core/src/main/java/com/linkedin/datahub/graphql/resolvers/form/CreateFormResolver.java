package com.linkedin.datahub.graphql.resolvers.form;

import static com.linkedin.datahub.graphql.resolvers.ResolverUtils.bindArgument;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.authorization.AuthorizationUtils;
import com.linkedin.datahub.graphql.concurrency.GraphQLConcurrencyUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.generated.CreateFormInput;
import com.linkedin.datahub.graphql.generated.CreatePromptInput;
import com.linkedin.datahub.graphql.generated.Form;
import com.linkedin.datahub.graphql.generated.FormPromptType;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteUtils;
import com.linkedin.datahub.graphql.resolvers.mutate.util.FormUtils;
import com.linkedin.datahub.graphql.types.form.FormMapper;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.form.FormInfo;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.service.FormService;
import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

public class CreateFormResolver implements DataFetcher<CompletableFuture<Form>> {

  private final EntityClient _entityClient;
  private final FormService _formService;

  public CreateFormResolver(
      @Nonnull final EntityClient entityClient, @Nonnull final FormService formService) {
    _entityClient = Objects.requireNonNull(entityClient, "entityClient must not be null");
    _formService = Objects.requireNonNull(formService, "formService must not be null");
  }

  @Override
  public CompletableFuture<Form> get(final DataFetchingEnvironment environment) throws Exception {
    final QueryContext context = environment.getContext();

    final CreateFormInput input =
        bindArgument(environment.getArgument("input"), CreateFormInput.class);
    final FormInfo formInfo = FormUtils.mapFormInfo(input);

    return GraphQLConcurrencyUtils.supplyAsync(
        () -> {
          try {
            if (!AuthorizationUtils.canManageForms(context)) {
              throw new AuthorizationException("Unable to create form. Please contact your admin.");
            }
            validatePrompts(input.getPrompts());

            Urn formUrn =
                _formService.createForm(context.getOperationContext(), formInfo, input.getId());
            // The service writes the form info and nothing else, so the response is read.
            EntityResponse response =
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    WrittenEntity.withoutAspects(formUrn),
                    FormMapper.REQUIRED_ASPECTS,
                    FormMapper.MAPPED_ASPECTS,
                    (opContext, urn) -> {
                      try {
                        return _entityClient.getV2(
                            opContext, Constants.FORM_ENTITY_NAME, urn, null);
                      } catch (Exception e) {
                        throw new RuntimeException(
                            String.format("Failed to retrieve form %s", urn), e);
                      }
                    });
            return FormMapper.map(context, response);
          } catch (DataHubGraphQLException e) {
            throw e;
          } catch (Exception e) {
            throw new RuntimeException(
                String.format("Failed to perform update against input %s", input), e);
          }
        },
        this.getClass().getSimpleName(),
        "get");
  }

  private void validatePrompts(@Nullable List<CreatePromptInput> prompts) {
    if (prompts == null) {
      return;
    }
    prompts.forEach(
        prompt -> {
          if (prompt.getType().equals(FormPromptType.STRUCTURED_PROPERTY)
              || prompt.getType().equals(FormPromptType.FIELDS_STRUCTURED_PROPERTY)) {
            if (prompt.getStructuredPropertyParams() == null) {
              throw new IllegalArgumentException(
                  "Provided prompt with type STRUCTURED_PROPERTY or FIELDS_STRUCTURED_PROPERTY and no structured property params");
            }
          }
        });
  }
}
