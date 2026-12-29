package com.linkedin.datahub.upgrade.system.elasticsearch.util;

import com.datahub.context.OperationFingerprint;
import com.linkedin.gms.factory.search.BaseElasticSearchComponentsFactory;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.RawResponse;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.time.Duration;
import org.apache.http.HttpEntity;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.stubbing.OngoingStubbing;
import org.mockito.verification.VerificationMode;
import org.opensearch.client.Request;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Unit tests for IndexRoleUtils class.
 *
 * <p>This test class covers all public methods in IndexRoleUtils, including:
 *
 * <ul>
 *   <li>Elasticsearch Cloud role and user creation
 *   <li>AWS OpenSearch role and user creation
 *   <li>Retry logic for transient failures
 *   <li>Proper handling of existing resources (409 conflicts)
 *   <li>Error scenarios and exception handling
 * </ul>
 */
public class IndexRoleUtilsTest {

  @Mock private BaseElasticSearchComponentsFactory.BaseElasticSearchComponents esComponents;
  @Mock private SearchClientShim searchClient;
  @Mock private RawResponse rawResponse;
  @Mock private ResponseException responseException;

  private OperationContext operationContext = TestOperationContexts.systemContextNoValidate();

  // These tests drive IndexRoleUtils' real retry paths (including retry-exhaustion cases). The
  // production wait between attempts is 2s, so without this override a handful of retry tests would
  // sleep for real -- the dominant cost of this class. Override to ~0 so the retry logic still runs
  // but the waits don't. Cleared after the class so it doesn't leak to others in the same fork.
  @BeforeClass
  public void disableRetryWaits() {
    IndexUtils.setRetryWaitOverrideForTesting(Duration.ofMillis(1));
  }

  @AfterClass
  public void restoreRetryWaits() {
    IndexUtils.clearRetryWaitOverrideForTesting();
  }

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);
    Mockito.when(esComponents.getSearchClient()).thenReturn(searchClient);
  }

  // ==================== Elasticsearch Cloud Role Tests ====================

  @Test
  public void testCreateElasticsearchCloudRole_Success() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    stubResponse(200, "OK");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test
  public void testCreateElasticsearchCloudRole_AlreadyExists() throws IOException {
    // Arrange
    String roleName = "existing_role";
    String prefix = "test_";

    stubResponse(409, "Conflict");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test
  public void testCreateElasticsearchCloudRole_ResponseException409() throws IOException {
    // Arrange
    String roleName = "existing_role";
    String prefix = "test_";

    stubResponseException(409, "Conflict");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateElasticsearchCloudRole_ResponseException500() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    stubResponseException(500, "Internal Server Error");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateElasticsearchCloudRole_RetryFailure() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock 5 consecutive failures to trigger retry exhaustion
    stubResponse(400, "Bad Request");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);
  }

  // ==================== Elasticsearch Cloud User Tests ====================

  @Test
  public void testCreateElasticsearchCloudUser_Success() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";
    String prefix = "test_";

    // Mock successful role creation
    stubResponse(200, "OK");

    // Act
    IndexRoleUtils.createElasticsearchCloudUser(
        operationContext, esComponents, roleName, username, password, prefix);

    // Assert
    // Should make 2 calls: one for role creation, one for user creation
    verifyRequests(Mockito.times(2));
  }

  @Test
  public void testCreateElasticsearchCloudUser_RoleAlreadyExists() throws IOException {
    // Arrange
    String roleName = "existing_role";
    String username = "test_user";
    String password = "test_password";
    String prefix = "test_";

    // Mock role already exists (409), then successful user creation
    whenRequest().thenReturn(rawResponse).thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(createStatusLine(409, "Conflict"))
        .thenReturn(createStatusLine(200, "OK"));

    // Act
    IndexRoleUtils.createElasticsearchCloudUser(
        operationContext, esComponents, roleName, username, password, prefix);

    // Assert
    verifyRequests(Mockito.times(2));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateElasticsearchCloudUser_RoleCreationFails() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";
    String prefix = "test_";

    // Mock role creation failure
    stubResponse(400, "Bad Request");

    // Act
    IndexRoleUtils.createElasticsearchCloudUser(
        operationContext, esComponents, roleName, username, password, prefix);
  }

  // ==================== AWS OpenSearch Role Tests ====================

  @Test
  public void testCreateAwsOpenSearchRole_Success() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    stubResponse(200, "OK");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test
  public void testCreateAwsOpenSearchRole_AlreadyExists() throws IOException {
    // Arrange
    String roleName = "existing_role";
    String prefix = "test_";

    stubResponse(409, "Conflict");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test
  public void testCreateAwsOpenSearchRole_ResponseException409() throws IOException {
    // Arrange
    String roleName = "existing_role";
    String prefix = "test_";

    stubResponseException(409, "Conflict");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchRole_ResponseException500() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    stubResponseException(500, "Internal Server Error");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchRole_RetryFailure() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock 5 consecutive failures to trigger retry exhaustion
    stubResponse(400, "Bad Request");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);
  }

  // ==================== AWS OpenSearch User Tests ====================

  @Test
  public void testCreateAwsOpenSearchUser_Success() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";

    // Mock successful user creation only (role should be created separately)
    stubResponse(200, "OK"); // PUT user

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);

    // Assert
    // Should make calls for user creation
    verifyRequests(Mockito.atLeast(1));
  }

  @Test
  public void testCreateAwsOpenSearchUser_AlreadyExists() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";

    // Mock user already exists (409)
    whenRequest().thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(createStatusLine(409, "Conflict")); // PUT user - already exists

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);

    // Assert
    // User creation attempted
    verifyRequests(Mockito.atLeast(1));
  }

  // ==================== AWS OpenSearch Role Mapping Tests ====================

  @Test
  public void testCreateAwsOpenSearchRoleMapping_Success() throws IOException {
    // Arrange
    String roleName = "test_role";
    String iamRoleArn = "arn:aws:iam::123456789012:role/test-role";

    stubResponse(200, "OK");

    // Act
    IndexRoleUtils.createAwsOpenSearchRoleMapping(
        operationContext, esComponents, roleName, iamRoleArn);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test
  public void testCreateAwsOpenSearchRoleMapping_AlreadyExists() throws IOException {
    // Arrange
    String roleName = "existing_role";
    String iamRoleArn = "arn:aws:iam::123456789012:role/test-role";

    stubResponse(409, "Conflict");

    // Act
    IndexRoleUtils.createAwsOpenSearchRoleMapping(
        operationContext, esComponents, roleName, iamRoleArn);

    // Assert
    verifyRequests(Mockito.times(1));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchRoleMapping_ResponseException500() throws IOException {
    // Arrange
    String roleName = "test_role";
    String iamRoleArn = "arn:aws:iam::123456789012:role/test-role";

    stubResponseException(500, "Internal Server Error");

    // Act
    IndexRoleUtils.createAwsOpenSearchRoleMapping(
        operationContext, esComponents, roleName, iamRoleArn);
  }

  // ==================== Retry Logic Tests ====================

  @Test
  public void testRetryLogic_TransientFailureThenSuccess() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock transient failure (400) followed by success (200)
    stubRetryThen(200, "OK");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);

    // Assert
    // Should retry once and succeed on second attempt
    verifyRequests(Mockito.times(2));
  }

  @Test
  public void testRetryLogic_TransientFailureThenConflict() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock transient failure (400) followed by conflict (409)
    stubRetryThen(409, "Conflict");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);

    // Assert
    // Should retry once and succeed on second attempt (409 is considered success)
    verifyRequests(Mockito.times(2));
  }

  // ==================== Endpoint Verification Tests ====================

  @Test
  public void testElasticsearchCloudRoleEndpoint() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    stubResponse(200, "OK");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);

    // Assert
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class),
            Mockito.argThat(
                request ->
                    request.getMethod().equals("PUT")
                        && request.getEndpoint().equals("/_security/role/" + roleName)));
  }

  @Test
  public void testAwsOpenSearchRoleEndpoint() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    stubResponse(200, "OK");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);

    // Assert
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class),
            Mockito.argThat(
                request ->
                    request.getMethod().equals("PUT")
                        && request
                            .getEndpoint()
                            .equals("/_opendistro/_security/api/roles/" + roleName)));
  }

  @Test
  public void testCreateElasticsearchCloudRole_OuterResponseException409() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock ResponseException with 409 status in the outer catch block
    stubResponseException(409, "Conflict");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);

    // Assert - Should handle 409 gracefully without throwing exception
    verifyRequests(Mockito.times(1));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateElasticsearchCloudRole_OuterResponseException500() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock ResponseException with 500 status in the outer catch block
    stubResponseException(500, "Internal Server Error");

    // Act
    IndexRoleUtils.createElasticsearchCloudRole(operationContext, esComponents, roleName, prefix);
  }

  @Test
  public void testCreateElasticsearchCloudUserInternal_OuterResponseException409()
      throws IOException {
    // Arrange
    String username = "test_user";
    String password = "test_password";
    String roleName = "test_role";

    // Mock ResponseException with 409 status in the outer catch block
    stubResponseException(409, "Conflict");

    // Act
    IndexRoleUtils.createElasticsearchCloudUser(
        operationContext, esComponents, roleName, username, password, "test_");

    // Assert - Should handle 409 gracefully without throwing exception
    verifyRequests(Mockito.atLeast(1));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateElasticsearchCloudUserInternal_OuterResponseException500()
      throws IOException {
    // Arrange
    String username = "test_user";
    String password = "test_password";
    String roleName = "test_role";

    // Mock ResponseException with 500 status in the outer catch block
    stubResponseException(500, "Internal Server Error");

    // Act
    IndexRoleUtils.createElasticsearchCloudUser(
        operationContext, esComponents, roleName, username, password, "test_");
  }

  @Test
  public void testCreateAwsOpenSearchRole_OuterResponseException409() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock ResponseException with 409 status in the outer catch block
    stubResponseException(409, "Conflict");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);

    // Assert - Should handle 409 gracefully without throwing exception
    verifyRequests(Mockito.times(1));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchRole_OuterResponseException500() throws IOException {
    // Arrange
    String roleName = "test_role";
    String prefix = "test_";

    // Mock ResponseException with 500 status in the outer catch block
    stubResponseException(500, "Internal Server Error");

    // Act
    IndexRoleUtils.createAwsOpenSearchRole(operationContext, esComponents, roleName, prefix);
  }

  @Test
  public void testCreateAwsOpenSearchUserInternal_OuterResponseException409() throws IOException {
    // Arrange
    String username = "test_user";
    String password = "test_password";
    String roleName = "test_role";

    // Mock ResponseException with 409 status in the outer catch block
    stubResponseException(409, "Conflict");

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);

    // Assert - Should handle 409 gracefully without throwing exception
    verifyRequests(Mockito.atLeast(1));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchUserInternal_OuterResponseException500() throws IOException {
    // Arrange
    String username = "test_user";
    String password = "test_password";
    String roleName = "test_role";

    // Mock ResponseException with 500 status in the outer catch block
    stubResponseException(500, "Internal Server Error");

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);
  }

  // ==================== IAM-Only Authentication Tests ====================

  @Test
  public void testCreateAwsOpenSearchUser_IamOnlyAuth_Success() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = null; // IAM-only, no password
    String iamRoleArn = "arn:aws:iam::123456789012:role/test-role";
    String prefix = "test_";

    // Mock successful user creation only (role should be created separately)
    stubResponse(200, "OK"); // PUT user

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, iamRoleArn);

    // Assert
    // Should make calls for user creation
    verifyRequests(Mockito.atLeast(1));
  }

  @Test
  public void testCreateAwsOpenSearchUser_PasswordBasedAuth_Success() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";
    String iamRoleArn = null; // No IAM role, password-based
    String prefix = "test_";

    // Mock successful user creation only (role should be created separately)
    stubResponse(200, "OK"); // PUT user

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, iamRoleArn);

    // Assert
    // Should make calls for user creation
    verifyRequests(Mockito.atLeast(1));
  }

  @Test
  public void testCreateAwsOpenSearchUser_IamOnlyAuth_EmptyIamRole() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = null;
    String iamRoleArn = ""; // Empty IAM role
    String prefix = "test_";

    // Mock successful user creation only (role should be created separately)
    stubResponse(200, "OK"); // PUT user

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, iamRoleArn);

    // Assert
    // Should make calls for user creation
    verifyRequests(Mockito.atLeast(1));
  }

  // ==================== AWS OpenSearch User Error Logging Tests ====================

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchUser_ErrorWithResponseBody() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";

    // Mock error response with response body
    HttpEntity mockEntity = stubBadRequestEntity();

    try {
      Mockito.when(mockEntity.getContent())
          .thenReturn(
              new java.io.ByteArrayInputStream("{\"error\":\"Invalid credentials\"}".getBytes()));
    } catch (Exception e) {
      // Handle exception
    }

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchUser_ResponseExceptionWithResponseBody() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";

    // Mock ResponseException with response body
    HttpEntity mockEntity = stubServerErrorEntity();

    try {
      Mockito.when(mockEntity.getContent())
          .thenReturn(new java.io.ByteArrayInputStream("{\"error\":\"Server error\"}".getBytes()));
    } catch (Exception e) {
      // Handle exception
    }

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchUser_RetryableErrorThenFailure() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";

    HttpEntity mockEntity = stubBadRequestEntity();

    try {
      Mockito.when(mockEntity.getContent())
          .thenReturn(
              new java.io.ByteArrayInputStream("{\"error\":\"Validation failed\"}".getBytes()));
    } catch (Exception e) {
      // Handle exception
    }

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);
  }

  // ==================== AWS OpenSearch Role Mapping Error Logging Tests ====================

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchRoleMapping_ErrorWithResponseBody() throws IOException {
    // Arrange
    String roleName = "test_role";
    String iamRoleArn = "arn:aws:iam::123456789012:role/test-role";

    // Mock error response with response body
    HttpEntity mockEntity = stubBadRequestEntity();

    try {
      Mockito.when(mockEntity.getContent())
          .thenReturn(
              new java.io.ByteArrayInputStream("{\"error\":\"Invalid IAM role\"}".getBytes()));
    } catch (Exception e) {
      // Handle exception
    }

    // Act
    IndexRoleUtils.createAwsOpenSearchRoleMapping(
        operationContext, esComponents, roleName, iamRoleArn);
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchRoleMapping_ResponseExceptionWithResponseBody()
      throws IOException {
    // Arrange
    String roleName = "test_role";
    String iamRoleArn = "arn:aws:iam::123456789012:role/test-role";

    // Mock ResponseException with response body
    HttpEntity mockEntity = stubServerErrorEntity();

    try {
      Mockito.when(mockEntity.getContent())
          .thenReturn(new java.io.ByteArrayInputStream("{\"error\":\"Mapping error\"}".getBytes()));
    } catch (Exception e) {
      // Handle exception
    }

    // Act
    IndexRoleUtils.createAwsOpenSearchRoleMapping(
        operationContext, esComponents, roleName, iamRoleArn);
  }

  // ==================== Response Body Extraction Tests ====================

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchUser_NoEntityReturnsNoResponseBody() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";

    // Mock error response without entity
    stubResponse(400, "Bad Request");
    // No entity set, so extractResponseBody should return "No response body"

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateAwsOpenSearchUser_EntityReadException() throws IOException {
    // Arrange
    String roleName = "test_role";
    String username = "test_user";
    String password = "test_password";

    // Mock error response with entity that throws exception on read
    HttpEntity mockEntity = stubBadRequestEntity();

    try {
      // Entity throws exception when reading
      Mockito.when(mockEntity.getContent()).thenThrow(new IOException("Cannot read entity"));
    } catch (IOException e) {
      // Expected
    }

    // Act
    IndexRoleUtils.createAwsOpenSearchUser(
        operationContext, esComponents, username, password, roleName, null);
  }

  // ==================== Helper Methods ====================

  /**
   * Creates a mock StatusLine with the specified status code and reason phrase.
   *
   * @param statusCode the HTTP status code
   * @param reasonPhrase the HTTP reason phrase
   * @return a mock StatusLine
   */
  private org.apache.http.StatusLine createStatusLine(int statusCode, String reasonPhrase) {
    return new org.apache.http.StatusLine() {
      @Override
      public int getStatusCode() {
        return statusCode;
      }

      @Override
      public String getReasonPhrase() {
        return reasonPhrase;
      }

      @Override
      public org.apache.http.ProtocolVersion getProtocolVersion() {
        return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
      }
    };
  }

  private HttpEntity stubBadRequestEntity() throws IOException {
    HttpEntity mockEntity = Mockito.mock(HttpEntity.class);

    stubResponse(400, "Bad Request");
    Mockito.when(rawResponse.getEntity()).thenReturn(mockEntity);
    return mockEntity;
  }

  private HttpEntity stubServerErrorEntity() throws IOException {
    Response mockResponse = Mockito.mock(Response.class);
    HttpEntity mockEntity = Mockito.mock(HttpEntity.class);

    whenRequest().thenThrow(responseException);
    Mockito.when(responseException.getResponse()).thenReturn(mockResponse);
    Mockito.when(mockResponse.getStatusLine())
        .thenReturn(createStatusLine(500, "Internal Server Error"));
    Mockito.when(mockResponse.getEntity()).thenReturn(mockEntity);
    return mockEntity;
  }

  private void stubRetryThen(int code, String reason) throws IOException {
    whenRequest().thenReturn(rawResponse).thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(createStatusLine(400, "Bad Request"))
        .thenReturn(createStatusLine(code, reason));
  }

  private OngoingStubbing<RawResponse> whenRequest() throws IOException {
    return Mockito.when(
        searchClient.performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)));
  }

  private void stubResponse(int code, String reason) throws IOException {
    whenRequest().thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine()).thenReturn(createStatusLine(code, reason));
  }

  private void stubResponseException(int code, String reason) throws IOException {
    whenRequest().thenThrow(responseException);
    Mockito.when(responseException.getResponse()).thenReturn(Mockito.mock(Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(createStatusLine(code, reason));
  }

  private void verifyRequests(VerificationMode mode) throws IOException {
    Mockito.verify(searchClient, mode)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }
}
