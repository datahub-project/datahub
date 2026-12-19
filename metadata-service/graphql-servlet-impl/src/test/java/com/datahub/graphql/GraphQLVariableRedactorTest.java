package com.datahub.graphql;

import static com.datahub.graphql.GraphQLVariableRedactor.REDACTED;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import graphql.GraphQLError;
import graphql.GraphqlErrorBuilder;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.testng.annotations.Test;

public class GraphQLVariableRedactorTest {

  private static final String UPDATE_SETTINGS =
      "mutation updateGlobalSettings($input: UpdateGlobalSettingsInput!) {"
          + " updateGlobalSettings(input: $input) }";

  @Test
  public void testMasksNestedCredentialsAndKeepsOtherFields() {
    Map<String, Object> variables =
        Map.of(
            "input",
            Map.of(
                "provider",
                Map.of(
                    "provider", "BEDROCK",
                    "apiKey", "sk-plaintext",
                    "awsRoleArn", "arn:aws:iam::123:role/r"),
                "oidc",
                Map.of(
                    "clientSecret", "oidc-secret",
                    "client_secret_urn", "urn:li:dataHubSecret:x",
                    "privateKeyId", "kid-1"),
                "headers",
                List.of(Map.of("botToken", "xoxb-1", "name", "slack"))));

    Map<String, Object> redacted = GraphQLVariableRedactor.redact(UPDATE_SETTINGS, variables);

    Map<?, ?> input = (Map<?, ?>) redacted.get("input");
    Map<?, ?> provider = (Map<?, ?>) input.get("provider");
    assertEquals(provider.get("apiKey"), REDACTED);
    assertEquals(provider.get("provider"), "BEDROCK");
    assertEquals(provider.get("awsRoleArn"), "arn:aws:iam::123:role/r");
    Map<?, ?> oidc = (Map<?, ?>) input.get("oidc");
    assertEquals(oidc.get("clientSecret"), REDACTED);
    assertEquals(oidc.get("client_secret_urn"), "urn:li:dataHubSecret:x");
    assertEquals(oidc.get("privateKeyId"), "kid-1");
    Map<?, ?> header = (Map<?, ?>) ((List<?>) input.get("headers")).get(0);
    assertEquals(header.get("botToken"), REDACTED);
    assertEquals(header.get("name"), "slack");
  }

  @Test
  public void testMasksValueOnlyForSecretMutations() {
    Map<String, Object> variables = Map.of("input", Map.of("name", "my-key", "value", "s3cr3t"));

    Map<?, ?> secretInput =
        (Map<?, ?>)
            GraphQLVariableRedactor.redact("mutation { createSecret(input: $input) }", variables)
                .get("input");
    assertEquals(secretInput.get("value"), REDACTED);
    assertEquals(secretInput.get("name"), "my-key");

    Map<?, ?> otherInput =
        (Map<?, ?>)
            GraphQLVariableRedactor.redact(
                    "mutation { upsertStructuredProperties(input: $input) }", variables)
                .get("input");
    assertEquals(otherInput.get("value"), "s3cr3t");
  }

  @Test
  public void testNullCredentialStaysNullAndNullQueryIsAccepted() {
    Map<String, Object> input = new HashMap<>();
    input.put("apiKey", null);
    input.put("value", "kept");

    Map<?, ?> redacted =
        (Map<?, ?>) GraphQLVariableRedactor.redact(null, Map.of("input", input)).get("input");

    // A cleared field logs as null, which shows the request cleared it rather than set it.
    assertNull(redacted.get("apiKey"));
    assertEquals(redacted.get("value"), "kept");
  }

  @Test
  public void testMasksConnectionBlobNestedAndTopLevel() {
    String upsertConnection = "mutation { upsertConnection(input: $input) }";

    Map<?, ?> nested =
        (Map<?, ?>)
            GraphQLVariableRedactor.redact(
                    upsertConnection,
                    Map.of("input", Map.of("id", "slack", "blob", "{\"bot_token\":\"xoxb-1\"}")))
                .get("input");
    assertEquals(nested.get("blob"), REDACTED);
    assertEquals(nested.get("id"), "slack");

    Map<String, Object> topLevel =
        GraphQLVariableRedactor.redact(
            "mutation upsert($blob: String!) { upsertConnection(input: {blob: $blob}) }",
            Map.of("blob", "{\"access_token\":\"oauth-1\"}"));
    assertEquals(topLevel.get("blob"), REDACTED);
  }

  @Test
  public void testMasksValueOfAuthHeaderEntriesOnly() {
    Map<String, Object> variables =
        Map.of(
            "input",
            Map.of(
                "customHeaders",
                List.of(
                    Map.of("key", "Authorization", "value", "Bearer abc"),
                    Map.of("key", "X-Api-Key", "value", "k-1"),
                    Map.of("key", "X-Request-Source", "value", "browser"))));

    List<?> headers =
        (List<?>)
            ((Map<?, ?>) GraphQLVariableRedactor.redact(UPDATE_SETTINGS, variables).get("input"))
                .get("customHeaders");

    assertEquals(((Map<?, ?>) headers.get(0)).get("value"), REDACTED);
    assertEquals(((Map<?, ?>) headers.get(0)).get("key"), "Authorization");
    assertEquals(((Map<?, ?>) headers.get(1)).get("value"), REDACTED);
    assertEquals(((Map<?, ?>) headers.get(2)).get("value"), "browser");
  }

  @Test
  public void testMasksClientAssertionInTokenParams() {
    Map<String, Object> variables =
        Map.of(
            "input",
            Map.of(
                "additionalTokenParams",
                List.of(
                    Map.of("key", "client_assertion", "value", "eyJ-assertion"),
                    Map.of("key", "resource", "value", "https://api.example.com"))));

    List<?> params =
        (List<?>)
            ((Map<?, ?>) GraphQLVariableRedactor.redact(UPDATE_SETTINGS, variables).get("input"))
                .get("additionalTokenParams");

    assertEquals(((Map<?, ?>) params.get(0)).get("value"), REDACTED);
    assertEquals(((Map<?, ?>) params.get(1)).get("value"), "https://api.example.com");
  }

  @Test
  public void testKeepsCredentialSettingsThatAreNotCredentials() {
    Map<String, Object> variables =
        Map.of(
            "input",
            Map.of(
                "credentialMode",
                "AWS_ROLE",
                "tokenAuthMethod",
                "private_key_jwt",
                "userApiKeyAuthLocation",
                "HEADER",
                "extractJwtAccessTokenClaims",
                true,
                "sharedApiKeyConfig",
                Map.of(
                    "credentialUrn", "urn:li:dataHubSecret:k",
                    "authHeaderName", "Authorization",
                    "sharedApiKey", "k-plaintext"),
                "secrets",
                List.of("s-1", "s-2")));

    Map<?, ?> input =
        (Map<?, ?>) GraphQLVariableRedactor.redact(UPDATE_SETTINGS, variables).get("input");

    assertEquals(input.get("credentialMode"), "AWS_ROLE");
    assertEquals(input.get("tokenAuthMethod"), "private_key_jwt");
    assertEquals(input.get("userApiKeyAuthLocation"), "HEADER");
    assertEquals(input.get("extractJwtAccessTokenClaims"), true);
    Map<?, ?> config = (Map<?, ?>) input.get("sharedApiKeyConfig");
    assertEquals(config.get("credentialUrn"), "urn:li:dataHubSecret:k");
    assertEquals(config.get("authHeaderName"), "Authorization");
    assertEquals(config.get("sharedApiKey"), REDACTED);
    assertEquals(input.get("secrets"), List.of(REDACTED, REDACTED));
  }

  @Test
  public void testLogStringNeverContainsCredential() {
    String logged =
        GraphQLVariableRedactor.toLogString(
            UPDATE_SETTINGS, Map.of("input", Map.of("apiKey", "sk-plaintext")), 2048);

    assertFalse(logged.contains("sk-plaintext"));
  }

  @Test
  public void testCredentialOperationLogsNoQueryTextOrValues() {
    // Inline value: only the query text holds the secret.
    String inline = "mutation { createSecret(input: {name: \"k\", value: \"SECRET-VALUE\"}) }";
    assertFalse(GraphQLVariableRedactor.queryForLog(inline, 2048).contains("SECRET-VALUE"));

    // Client-chosen variable name: the name-based rules don't recognise "v".
    String named = "mutation($v: String!) { createSecret(input: {name: \"k\", value: $v}) }";
    Map<String, Object> variables =
        GraphQLVariableRedactor.redact(named, Map.of("v", "SECRET-VALUE"));
    assertEquals(variables, Map.of("v", REDACTED));
  }

  @Test
  public void testCredentialOperationLogsNoErrorMessages() {
    // graphql-java echoes the offending inline input in some validation messages.
    String inline = "mutation { createSecret(input: {name: \"k\", value: \"SECRET-VALUE\"}) }";
    List<GraphQLError> errors =
        List.of(
            GraphqlErrorBuilder.newError()
                .message("Validation error: input {name: \"k\", value: \"SECRET-VALUE\"}")
                .build());

    assertFalse(GraphQLVariableRedactor.errorsForLog(inline, errors).contains("SECRET-VALUE"));
    assertTrue(
        GraphQLVariableRedactor.errorsForLog(UPDATE_SETTINGS, errors).contains("Validation error"));
  }

  @Test
  public void testCredentialOperationLogsNoResponse() {
    String inline = "mutation { createSecret(input: {name: \"k\", value: \"SECRET-VALUE\"}) }";
    String response = "{\"errors\":[{\"message\":\"bad input SECRET-VALUE\"}]}";

    assertFalse(GraphQLVariableRedactor.responseForLog(inline, response).contains("SECRET-VALUE"));
    assertEquals(GraphQLVariableRedactor.responseForLog(UPDATE_SETTINGS, response), response);
  }

  @Test
  public void testOtherOperationsStillLogTheirQuery() {
    assertEquals(GraphQLVariableRedactor.queryForLog(UPDATE_SETTINGS, 2048), UPDATE_SETTINGS);
  }

  @Test
  public void testAcceptRoleLogsNoInviteToken() {
    // The web app's shape: the field name marks the token.
    String webApp = "mutation acceptRole($input: AcceptRoleInput!) { acceptRole(input: $input) }";
    assertFalse(
        GraphQLVariableRedactor.toLogString(
                webApp, Map.of("input", Map.of("inviteToken", "RAW-INVITE")), 2048)
            .contains("RAW-INVITE"));

    // Client-chosen variable name: the name-based rules don't recognise "t".
    String named = "mutation($t: String!) { acceptRole(input: {inviteToken: $t}) }";
    assertEquals(
        GraphQLVariableRedactor.redact(named, Map.of("t", "RAW-INVITE")), Map.of("t", REDACTED));

    // Inline token: only the query text holds it.
    String inline = "mutation { acceptRole(input: {inviteToken: \"RAW-INVITE\"}) }";
    assertFalse(GraphQLVariableRedactor.queryForLog(inline, 2048).contains("RAW-INVITE"));
    List<GraphQLError> errors =
        List.of(GraphqlErrorBuilder.newError().message("bad token RAW-INVITE").build());
    assertFalse(GraphQLVariableRedactor.errorsForLog(inline, errors).contains("RAW-INVITE"));
  }
}
