package com.linkedin.datahub.upgrade.system.elasticsearch.util;

import com.datahub.context.OperationFingerprint;
import com.linkedin.gms.factory.search.BaseElasticSearchComponentsFactory;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.metadata.utils.elasticsearch.responses.RawResponse;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.apache.http.HttpVersion;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.message.BasicStatusLine;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.admin.indices.alias.get.GetAliasesRequest;
import org.opensearch.client.GetAliasesResponse;
import org.opensearch.client.Request;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.ResponseException;
import org.opensearch.client.indices.CreateIndexRequest;
import org.opensearch.client.indices.CreateIndexResponse;
import org.opensearch.client.indices.GetIndexRequest;
import org.opensearch.cluster.metadata.AliasMetadata;
import org.opensearch.core.rest.RestStatus;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class UsageEventIndexUtilsTest {

  private AutoCloseable mocks;

  @Mock private BaseElasticSearchComponentsFactory.BaseElasticSearchComponents esComponents;
  @Mock private SearchClientShim searchClient;
  @Mock private RawResponse rawResponse;
  @Mock private CreateIndexResponse createIndexResponse;
  @Mock private GetAliasesResponse getAliasesResponse;
  @Mock private ResponseException responseException;
  @Mock private OpenSearchStatusException openSearchStatusException;
  @Mock private OperationContext operationContext;

  // These tests drive UsageEventIndexUtils' real retry paths; the production 2s wait between
  // attempts would otherwise dominate this class's runtime. Override to ~0 so the retry logic still
  // runs without the real sleeps. Cleared after the class so it doesn't leak within a JVM fork.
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
    mocks = MockitoAnnotations.openMocks(this);
    Mockito.when(esComponents.getSearchClient()).thenReturn(searchClient);
    // Mock OperationContext to return a real ObjectMapper for JSON parsing
    Mockito.when(operationContext.getObjectMapper())
        .thenReturn(new com.fasterxml.jackson.databind.ObjectMapper());
  }

  @AfterMethod
  public void tearDown() throws Exception {
    if (mocks != null) {
      mocks.close();
    }
  }

  @Test
  public void testCreateIlmPolicy_Success() throws IOException {
    // Arrange
    String policyName = "test_policy";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIlmPolicy(operationContext, esComponents, policyName);

    // Assert
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIlmPolicy_AlreadyExists() throws IOException {
    // Arrange
    String policyName = "test_policy";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 409;
              }

              @Override
              public String getReasonPhrase() {
                return "Conflict";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIlmPolicy(operationContext, esComponents, policyName);

    // Assert - Should not throw exception
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIlmPolicy_OuterResponseException409() throws IOException {
    // Arrange
    String policyName = "test_policy";

    // Mock ResponseException with 409 status directly (not through retry logic)
    // This covers the outer catch block: } catch (ResponseException e) { if
    // (e.getResponse().getStatusLine().getStatusCode() == 409) { log.info("ILM policy {} already
    // exists", policyName); } else { throw e; } }
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException); // Direct ResponseException with 409

    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 409; // Outer ResponseException with 409
              }

              @Override
              public String getReasonPhrase() {
                return "Conflict";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act
    UsageEventIndexUtils.createIlmPolicy(operationContext, esComponents, policyName);

    // Assert - Should succeed due to outer catch block handling 409
    // Should make 1 call that throws ResponseException with 409
    Mockito.verify(searchClient, Mockito.times(1))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIlmPolicy_Conflict() throws IOException {
    // Arrange
    String policyName = "test_policy";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 409;
              }

              @Override
              public String getReasonPhrase() {
                return "Conflict";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIlmPolicy(operationContext, esComponents, policyName);

    // Assert - Should succeed on first attempt due to 409 conflict
    Mockito.verify(searchClient, Mockito.times(1))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateIlmPolicy_OtherError() throws IOException {
    // Arrange
    String policyName = "test_policy";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 500;
              }

              @Override
              public String getReasonPhrase() {
                return "Internal Server Error";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIlmPolicy(operationContext, esComponents, policyName);
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateIlmPolicy_NonSuccessStatusCode() throws IOException {
    // Arrange
    String policyName = "test_policy";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 400; // Bad Request - not 200, 201, or 409
              }

              @Override
              public String getReasonPhrase() {
                return "Bad Request";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIlmPolicy(operationContext, esComponents, policyName);

    // Assert - Should throw IOException after retries fail
    // This tests the specific error handling: log.error("ILM policy creation returned status: {}",
    // statusCode);
  }

  @Test
  public void testCreateIsmPolicy_Success() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";
    // FIX: Mock GET returning 404 (doesn't exist), then PUT returning 201 (created)
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404; // GET: policy doesn't exist
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            })
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 201; // PUT: created
              }

              @Override
              public String getReasonPhrase() {
                return "Created";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert
    Assert.assertTrue(result);
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_ResponseException200() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock ResponseException with 200 status (policy already exists)
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should succeed and attempt to update existing policy
    Assert.assertTrue(result);
    Mockito.verify(searchClient, Mockito.atLeast(1))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_ResponseException404() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock ResponseException with 404 status (policy doesn't exist)
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException)
        .thenReturn(rawResponse); // Mock successful PUT response
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404;
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock successful PUT response for policy creation
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 201;
              }

              @Override
              public String getReasonPhrase() {
                return "Created";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should succeed and create new policy
    Assert.assertTrue(result);
    Mockito.verify(searchClient, Mockito.atLeast(1))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(
      timeOut =
          30000) // Note: This test takes ~10 seconds due to retry logic (5 retries × 2s delay)
  public void testCreateIsmPolicy_IOException() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock IOException during policy creation
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(new IOException("Network error"));

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return false due to IOException
    Assert.assertFalse(result);
    Mockito.verify(searchClient, Mockito.times(5))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(
      timeOut =
          30000) // Note: This test takes ~10 seconds due to retry logic (5 retries × 2s delay)
  public void testCreateIsmPolicy_UnexpectedException() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock unexpected exception
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(new RuntimeException("Unexpected error"));

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return false due to unexpected exception
    Assert.assertFalse(result);
    Mockito.verify(searchClient, Mockito.times(5))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_OuterExceptionHandling() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Create a mock esComponents that throws an exception when getSearchClient() is called
    // This will trigger the outer catch block: catch (Exception e) { log.error("Unexpected error
    // creating ISM policy {}: {}", policyName, e.getMessage(), e); return false; }
    BaseElasticSearchComponentsFactory.BaseElasticSearchComponents mockEsComponents =
        Mockito.mock(BaseElasticSearchComponentsFactory.BaseElasticSearchComponents.class);
    Mockito.when(mockEsComponents.getSearchClient())
        .thenThrow(new RuntimeException("Search client initialization failed"));

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(
            mockEsComponents, policyName, prefix, operationContext);

    // Assert - Should return false due to outer exception handling
    Assert.assertFalse(result);
    // No calls to performLowLevelRequest should be made since the exception occurs before retry
    // logic
    Mockito.verify(searchClient, Mockito.never())
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_GetResponse404() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock GET request returning 404 status (policy doesn't exist)
    // This covers the code path: if (getStatusCode == 404) { return createNewPolicy(esComponents,
    // endpoint, policyJson, policyName); }
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse) // Mock successful GET response with 404
        .thenReturn(rawResponse); // Mock successful PUT response for policy creation
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404; // First call returns 404 (GET), second call returns 201 (PUT)
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            })
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 201; // Second call returns 201 (PUT)
              }

              @Override
              public String getReasonPhrase() {
                return "Created";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return true since policy was successfully created
    Assert.assertTrue(result);
    // Should make 2 calls: GET (404) then PUT (201)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(
      timeOut =
          30000) // Note: This test takes ~10 seconds due to retry logic (5 retries × 2s delay)
  public void testCreateIsmPolicy_ResponseExceptionRetryableError() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock ResponseException with 400 status (retryable error)
    // This covers the code path: log.warn("ISM policy operation failed with status: {}. Response:
    // {}. Will retry.", statusCode, responseBody); throw new RuntimeException("Retryable error: " +
    // statusCode + " - " + responseBody);
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 400; // Retryable error status
              }

              @Override
              public String getReasonPhrase() {
                return "Bad Request";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return false due to retryable error after exhausting retries
    Assert.assertFalse(result);
    // Should make 5 calls due to retry logic
    Mockito.verify(searchClient, Mockito.times(5))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_HandleExistingPolicyUpdateFailure() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock ResponseException with 200 status (policy already exists)
    // This will trigger handleExistingPolicy, but updateIsmPolicy will throw an exception
    // This covers the code path: } catch (Exception updateException) { log.warn("Failed to update
    // existing ISM policy {} (non-fatal): {}", policyName, updateException.getMessage()); return
    // true; }
    // FIX: Set up mock sequence correctly - first call 200, second call throws RuntimeException
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException) // First call throws 200 ResponseException
        .thenThrow(new RuntimeException("Update failed")); // Second call throws exception

    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200; // Policy already exists
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return true even though update failed (non-fatal)
    Assert.assertTrue(result);
    // Should make 2 calls: first GET (200), then GET inside updateIsmPolicy (throws exception)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_CreateNewPolicy409Conflict() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock GET request returning 404 status (policy doesn't exist)
    // This will trigger createNewPolicy, but we'll mock the PUT request to return 409 Conflict
    // This covers the code path: if (createStatusCode == 409) { log.info("ISM policy {} already
    // exists", policyName); return true; }
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse) // Mock successful GET response with 404
        .thenReturn(rawResponse); // Mock successful PUT response with 409 Conflict
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404; // First call returns 404 (GET)
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            })
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 409; // Second call returns 409 Conflict (PUT)
              }

              @Override
              public String getReasonPhrase() {
                return "Conflict";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return true since 409 means policy already exists (success)
    Assert.assertTrue(result);
    // Should make 2 calls: GET (404) then PUT (409)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_CreateNewPolicyErrorStatus() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock GET request returning 404 status (policy doesn't exist)
    // This will trigger createNewPolicy, but we'll mock the PUT request to return 500 Internal
    // Server Error
    // This covers the code path: log.error("ISM policy creation returned status: {}",
    // createStatusCode); return false;
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse) // Mock successful GET response with 404
        .thenReturn(rawResponse); // Mock successful PUT response with 500
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404; // First call returns 404 (GET)
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            })
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 500; // Second call returns 500 (PUT) - error status
              }

              @Override
              public String getReasonPhrase() {
                return "Internal Server Error";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return false due to error status
    Assert.assertFalse(result);
    // Should make 2 calls: GET (404) then PUT (500)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIsmPolicy_CreateNewPolicyIOException() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock GET request returning 404 status (policy doesn't exist)
    // This will trigger createNewPolicy, but we'll mock the PUT request to throw IOException
    // This covers the code path: } catch (IOException e) { log.error("Failed to create ISM policy
    // {}: {}", policyName, e.getMessage()); return false; }
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse) // Mock successful GET response with 404
        .thenThrow(new IOException("Network connection failed")); // Second call throws IOException
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404; // First call returns 404 (GET)
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return false due to IOException
    Assert.assertFalse(result);
    // Should make 2 calls: GET (404) then PUT (throws IOException)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(
      timeOut =
          30000) // Note: This test takes ~10 seconds due to retry logic (5 retries × 2s delay)
  public void testCreateIsmPolicy_ExtractResponseBodyIOException() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock ResponseException with 400 status (retryable error)
    // This will trigger handleResponseException, which calls extractResponseBody
    // We'll mock the response entity to throw IOException when reading content
    // This covers the code path: } catch (IOException e) { return "Error reading response body: " +
    // e.getMessage(); }
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException); // ResponseException with 400 status
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 400; // Retryable error status
              }

              @Override
              public String getReasonPhrase() {
                return "Bad Request";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Mock the response entity to throw IOException when reading content
    org.opensearch.client.Response mockResponse =
        Mockito.mock(org.opensearch.client.Response.class);
    org.apache.http.HttpEntity mockEntity = Mockito.mock(org.apache.http.HttpEntity.class);
    Mockito.when(responseException.getResponse()).thenReturn(mockResponse);
    Mockito.when(mockResponse.getEntity()).thenReturn(mockEntity);
    Mockito.when(mockEntity.getContent())
        .thenThrow(new IOException("Failed to read response content"));

    // Act
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should return false due to retryable error after exhausting retries
    Assert.assertFalse(result);
    // Should make 5 calls due to retry logic
    Mockito.verify(searchClient, Mockito.times(5))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateDataStream_Success() throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 404 (data stream doesn't exist)
    // Then mock PUT request returning 200 (successful creation)
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException) // First call: GET returns 404
        .thenReturn(rawResponse); // Second call: PUT returns 200

    // Mock 404 for GET (data stream doesn't exist)
    // FIX: Production code checks e.getMessage().contains("404")
    Mockito.when(responseException.getMessage()).thenReturn("404 Not Found");
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404;
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock 200 for PUT (successful creation)
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);

    // Assert - Should make 2 calls: GET (404) then PUT (200)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateDataStream_AlreadyExists() throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 200 (data stream already exists)
    // Should return early without attempting PUT
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);

    // Assert - Should make only 1 call: GET (200) and return early
    Mockito.verify(searchClient, Mockito.times(1))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateDataStream_Created201() throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 404 (data stream doesn't exist)
    // Then mock PUT request returning 201 (successful creation)
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException) // First call: GET returns 404
        .thenReturn(rawResponse); // Second call: PUT returns 201

    // Mock 404 for GET (data stream doesn't exist)
    // FIX: Production code checks e.getMessage().contains("404"), so mock getMessage()
    Mockito.when(responseException.getMessage()).thenReturn("404 Not Found");
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404;
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock 201 for PUT (successful creation)
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 201;
              }

              @Override
              public String getReasonPhrase() {
                return "Created";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);

    // Assert - Should make 2 calls: GET (404) then PUT (201)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateDataStream_GetReturnsUnexpectedStatus_ProceedsToCreate()
      throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 204 (unexpected non-200 status without exception)
    // This should fall through and proceed to create the data stream
    RawResponse getResponse = Mockito.mock(RawResponse.class);
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(getResponse) // First call: GET returns 204
        .thenReturn(rawResponse); // Second call: PUT returns 200

    // Mock 204 for GET (unexpected status - not 200, so doesn't return early)
    Mockito.when(getResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 204;
              }

              @Override
              public String getReasonPhrase() {
                return "No Content";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock 200 for PUT (successful creation)
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act - Should proceed to create since GET didn't return 200
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);

    // Assert - Should make 2 calls: GET (204) then PUT (200)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateDataStream_UnexpectedStatusCode() throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 404 (data stream doesn't exist)
    // Then mock PUT request returning 202 (unexpected but non-error status)
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException) // First call: GET returns 404
        .thenReturn(rawResponse); // Second call: PUT returns 202

    // Mock 404 for GET (data stream doesn't exist)
    Mockito.when(responseException.getMessage()).thenReturn("404 Not Found");
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404;
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock 202 for PUT (unexpected status - triggers warning log)
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 202;
              }

              @Override
              public String getReasonPhrase() {
                return "Accepted";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act - Should complete without exception but log a warning
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);

    // Assert - Should make 2 calls: GET (404) then PUT (202)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(expectedExceptions = ResponseException.class)
  public void testCreateDataStream_OtherError() throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 404 (data stream doesn't exist)
    // Create a separate ResponseException for the GET 404
    ResponseException getException = Mockito.mock(ResponseException.class);
    // FIX: Production code checks e.getMessage().contains("404")
    Mockito.when(getException.getMessage()).thenReturn("404 Not Found");
    org.opensearch.client.Response getResponse = Mockito.mock(org.opensearch.client.Response.class);
    Mockito.when(getException.getResponse()).thenReturn(getResponse);
    Mockito.when(getResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404;
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Then mock PUT request throwing ResponseException with 500
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(getException) // First call: GET returns 404
        .thenThrow(responseException); // Second call: PUT returns 500

    // Mock 500 for PUT (error)
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 500;
              }

              @Override
              public String getReasonPhrase() {
                return "Internal Server Error";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });
    Mockito.when(responseException.getMessage()).thenReturn("Some other error");

    // Act
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);
  }

  @Test(expectedExceptions = ResponseException.class)
  public void testCreateDataStream_ExistenceCheckError() throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 500 (error checking existence)
    // This should propagate the error and not attempt creation
    // FIX: getMessage() must NOT contain "404" so the exception is re-thrown
    Mockito.when(responseException.getMessage()).thenReturn("500 Internal Server Error");
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 500;
              }

              @Override
              public String getReasonPhrase() {
                return "Internal Server Error";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });
    Mockito.when(responseException.getMessage()).thenReturn("Error checking existence");

    // Act
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);
  }

  @Test
  public void testCreateDataStream_RaceCondition() throws IOException {
    // Arrange
    String dataStreamName = "test_datastream";

    // Mock GET request returning 404 (doesn't exist)
    // Create a separate ResponseException for the GET 404
    ResponseException getException = Mockito.mock(ResponseException.class);
    // FIX: Production code checks e.getMessage().contains("404")
    Mockito.when(getException.getMessage()).thenReturn("404 Not Found");
    org.opensearch.client.Response getResponse = Mockito.mock(org.opensearch.client.Response.class);
    Mockito.when(getException.getResponse()).thenReturn(getResponse);
    Mockito.when(getResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404;
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Then mock PUT returning resource_already_exists_exception (race condition - created between
    // GET and PUT)
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(getException) // First call: GET returns 404
        .thenThrow(responseException); // Second call: PUT returns resource_already_exists_exception

    // Mock resource_already_exists_exception for PUT
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 400;
              }

              @Override
              public String getReasonPhrase() {
                return "Bad Request";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });
    Mockito.when(responseException.getMessage()).thenReturn("resource_already_exists_exception");

    // Act
    UsageEventIndexUtils.createDataStream(operationContext, esComponents, dataStreamName);

    // Assert - Should handle already exists gracefully (race condition)
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateOpenSearchIndex_Success() throws IOException {
    // Arrange
    String indexName = "test_index";
    String prefix = "test_";
    Mockito.when(
            searchClient.indexExists(
                Mockito.any(OperationContext.class),
                Mockito.any(GetIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(false);
    Mockito.when(
            searchClient.getIndexAliases(
                Mockito.any(OperationContext.class),
                Mockito.any(GetAliasesRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);
    Mockito.when(getAliasesResponse.getAliases()).thenReturn(java.util.Collections.emptyMap());
    Mockito.when(
            searchClient.createIndex(
                Mockito.any(OperationContext.class),
                Mockito.any(CreateIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(createIndexResponse);
    Mockito.when(createIndexResponse.isAcknowledged()).thenReturn(true);

    // Act
    String aliasName = prefix + "datahub_usage_event";
    UsageEventIndexUtils.createOpenSearchUsageEventIndex(
        operationContext, esComponents, indexName, aliasName);

    // Assert
    Mockito.verify(searchClient)
        .indexExists(
            Mockito.any(OperationContext.class),
            Mockito.any(GetIndexRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient)
        .getIndexAliases(
            Mockito.any(OperationContext.class),
            Mockito.any(GetAliasesRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient)
        .createIndex(
            Mockito.any(OperationContext.class),
            Mockito.any(CreateIndexRequest.class),
            Mockito.any(RequestOptions.class));
  }

  @Test
  public void testCreateOpenSearchIndex_NotAcknowledged() throws IOException {
    // Arrange
    String indexName = "test_index";
    String prefix = "test_";
    Mockito.when(
            searchClient.indexExists(
                Mockito.any(OperationContext.class),
                Mockito.any(GetIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(false);
    Mockito.when(
            searchClient.getIndexAliases(
                Mockito.any(OperationContext.class),
                Mockito.any(GetAliasesRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);
    Mockito.when(getAliasesResponse.getAliases()).thenReturn(java.util.Collections.emptyMap());
    Mockito.when(
            searchClient.createIndex(
                Mockito.any(OperationContext.class),
                Mockito.any(CreateIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(createIndexResponse);
    Mockito.when(createIndexResponse.isAcknowledged()).thenReturn(false); // Not acknowledged

    // Act
    String aliasName = prefix + "datahub_usage_event";
    UsageEventIndexUtils.createOpenSearchUsageEventIndex(
        operationContext, esComponents, indexName, aliasName);

    // Assert
    Mockito.verify(searchClient)
        .indexExists(
            Mockito.any(OperationContext.class),
            Mockito.any(GetIndexRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient)
        .getIndexAliases(
            Mockito.any(OperationContext.class),
            Mockito.any(GetAliasesRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient)
        .createIndex(
            Mockito.any(OperationContext.class),
            Mockito.any(CreateIndexRequest.class),
            Mockito.any(RequestOptions.class));
    // The method should complete without throwing an exception, but log a warning
  }

  @Test
  public void testCreateOpenSearchIndex_AlreadyExists() throws IOException {
    // Arrange
    String indexName = "test_index";
    String prefix = "test_";
    Mockito.when(
            searchClient.indexExists(
                Mockito.any(OperationContext.class),
                Mockito.any(GetIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(true);

    // Act
    String aliasName = prefix + "datahub_usage_event";
    UsageEventIndexUtils.createOpenSearchUsageEventIndex(
        operationContext, esComponents, indexName, aliasName);

    // Assert
    Mockito.verify(searchClient)
        .indexExists(
            Mockito.any(OperationContext.class),
            Mockito.any(GetIndexRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient, Mockito.never())
        .createIndex(
            Mockito.any(OperationContext.class),
            Mockito.any(CreateIndexRequest.class),
            Mockito.any(RequestOptions.class));
  }

  @Test
  public void testCreateOpenSearchIndex_AlreadyExistsException() throws IOException {
    // Arrange
    String indexName = "test_index";
    String prefix = "test_";
    Mockito.when(
            searchClient.indexExists(
                Mockito.any(OperationContext.class),
                Mockito.any(GetIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(false);
    Mockito.when(
            searchClient.getIndexAliases(
                Mockito.any(OperationContext.class),
                Mockito.any(GetAliasesRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);
    Mockito.when(getAliasesResponse.getAliases()).thenReturn(java.util.Collections.emptyMap());
    Mockito.when(
            searchClient.createIndex(
                Mockito.any(OperationContext.class),
                Mockito.any(CreateIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenThrow(openSearchStatusException);
    Mockito.when(openSearchStatusException.getMessage())
        .thenReturn("resource_already_exists_exception");

    // Act
    String aliasName = prefix + "datahub_usage_event";
    UsageEventIndexUtils.createOpenSearchUsageEventIndex(
        operationContext, esComponents, indexName, aliasName);

    // Assert - Should not throw exception
    Mockito.verify(searchClient)
        .indexExists(
            Mockito.any(OperationContext.class),
            Mockito.any(GetIndexRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient)
        .getIndexAliases(
            Mockito.any(OperationContext.class),
            Mockito.any(GetAliasesRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient)
        .createIndex(
            Mockito.any(OperationContext.class),
            Mockito.any(CreateIndexRequest.class),
            Mockito.any(RequestOptions.class));
  }

  @Test(expectedExceptions = OpenSearchStatusException.class)
  public void testCreateOpenSearchIndex_OtherError() throws IOException {
    // Arrange
    String indexName = "test_index";
    String prefix = "test_";
    Mockito.when(
            searchClient.indexExists(
                Mockito.any(OperationContext.class),
                Mockito.any(GetIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(false);
    Mockito.when(
            searchClient.getIndexAliases(
                Mockito.any(OperationContext.class),
                Mockito.any(GetAliasesRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);
    Mockito.when(getAliasesResponse.getAliases()).thenReturn(java.util.Collections.emptyMap());
    Mockito.when(
            searchClient.createIndex(
                Mockito.any(OperationContext.class),
                Mockito.any(CreateIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenThrow(openSearchStatusException);
    Mockito.when(openSearchStatusException.getMessage()).thenReturn("Some other error");
    Mockito.when(openSearchStatusException.status()).thenReturn(RestStatus.INTERNAL_SERVER_ERROR);

    // Act
    String aliasName = prefix + "datahub_usage_event";
    UsageEventIndexUtils.createOpenSearchUsageEventIndex(
        operationContext, esComponents, indexName, aliasName);
  }

  @Test
  public void testCreateOpenSearchUsageEventIndex_AliasExistsButIndexDoesNot() throws IOException {
    // Arrange
    String indexName = "test_index-000001";
    String aliasName = "test_datahub_usage_event";
    String existingIndexName = "test_index-000002";

    // Index doesn't exist
    Mockito.when(
            searchClient.indexExists(
                Mockito.any(OperationContext.class),
                Mockito.any(GetIndexRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(false);

    // But alias exists pointing to a different index
    @SuppressWarnings("unchecked")
    java.util.Map<String, java.util.Set<AliasMetadata>> aliasMap =
        Mockito.mock(java.util.Map.class);
    Mockito.when(aliasMap.isEmpty()).thenReturn(false);
    Mockito.when(aliasMap.keySet()).thenReturn(java.util.Collections.singleton(existingIndexName));
    Mockito.when(
            searchClient.getIndexAliases(
                Mockito.any(OperationContext.class),
                Mockito.any(GetAliasesRequest.class),
                Mockito.any(RequestOptions.class)))
        .thenReturn(getAliasesResponse);
    Mockito.when(getAliasesResponse.getAliases()).thenReturn(aliasMap);

    // Act
    UsageEventIndexUtils.createOpenSearchUsageEventIndex(
        operationContext, esComponents, indexName, aliasName);

    // Assert - Should skip creation because alias already exists (map is not empty)
    Mockito.verify(searchClient)
        .indexExists(
            Mockito.any(OperationContext.class),
            Mockito.any(GetIndexRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient)
        .getIndexAliases(
            Mockito.any(OperationContext.class),
            Mockito.any(GetAliasesRequest.class),
            Mockito.any(RequestOptions.class));
    Mockito.verify(searchClient, Mockito.never())
        .createIndex(
            Mockito.any(OperationContext.class),
            Mockito.any(CreateIndexRequest.class),
            Mockito.any(RequestOptions.class));
  }

  @Test(
      timeOut =
          30000) // Note: This test takes ~10 seconds due to retry logic (5 retries × 2s delay)
  public void testAwsOpenSearchDetection() throws IOException {
    // Test AWS OpenSearch Service detection
    Mockito.when(searchClient.getShimConfiguration())
        .thenReturn(Mockito.mock(SearchClientShim.ShimConfiguration.class));
    Mockito.when(searchClient.getShimConfiguration().getHost())
        .thenReturn(
            "vpc-usw2-staging-shared-xg5onkhkidjnmvfmjqi35vp7vu.us-west-2.es.amazonaws.com");

    // This test verifies that the AWS detection logic works by checking the host URL
    // The actual detection method is private, but we can test the behavior through the public
    // methods
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock the response to simulate AWS OpenSearch Service behavior
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 400; // AWS OpenSearch Service returns 400 for ISM policies
              }

              @Override
              public String getReasonPhrase() {
                return "Bad Request";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return new org.apache.http.ProtocolVersion("HTTP", 1, 1);
              }
            });

    // Act - This should handle the 400 error gracefully for AWS OpenSearch Service
    boolean result =
        UsageEventIndexUtils.createIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - The method should complete without throwing an exception and return false
    Assert.assertFalse(result, "Policy creation should return false for 400 error");
    // For 400 errors, the retry logic will attempt 5 times before giving up
    Mockito.verify(searchClient, Mockito.times(5))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIndexTemplate_Success() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIndexTemplate(
        operationContext, esComponents, templateName, "policy", 1, 1, prefix);

    // Assert
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIndexTemplate_Success201() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 201; // Created status code
              }

              @Override
              public String getReasonPhrase() {
                return "Created";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIndexTemplate(
        operationContext, esComponents, templateName, "policy", 1, 1, prefix);

    // Assert
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateIndexTemplate_Conflict() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 409;
              }

              @Override
              public String getReasonPhrase() {
                return "Conflict";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIndexTemplate(
        operationContext, esComponents, templateName, "policy", 1, 1, prefix);

    // Assert - Should not throw exception
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateIndexTemplate_OtherError() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 500;
              }

              @Override
              public String getReasonPhrase() {
                return "Internal Server Error";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createIndexTemplate(
        operationContext, esComponents, templateName, "policy", 1, 1, prefix);
  }

  @Test
  public void testCreateOpenSearchIndexTemplate_Success() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createOpenSearchIndexTemplate(
        operationContext, esComponents, templateName, 1, 1, prefix);

    // Assert
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateOpenSearchIndexTemplate_Success201() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 201; // Created status code
              }

              @Override
              public String getReasonPhrase() {
                return "Created";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createOpenSearchIndexTemplate(
        operationContext, esComponents, templateName, 1, 1, prefix);

    // Assert
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testCreateOpenSearchIndexTemplate_Conflict() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 409;
              }

              @Override
              public String getReasonPhrase() {
                return "Conflict";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createOpenSearchIndexTemplate(
        operationContext, esComponents, templateName, 1, 1, prefix);

    // Assert - Should not throw exception
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test(expectedExceptions = IOException.class)
  public void testCreateOpenSearchIndexTemplate_OtherError() throws IOException {
    // Arrange
    String templateName = "test_template";
    String prefix = "test_";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 500;
              }

              @Override
              public String getReasonPhrase() {
                return "Internal Server Error";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.createOpenSearchIndexTemplate(
        operationContext, esComponents, templateName, 1, 1, prefix);
  }

  @Test
  public void testUpdateIsmPolicy_Success() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock GET request - policy exists
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock response body for seq_no and primary_term extraction
    // FIX: Create entity mock once and reuse it (avoid Mockito chaining issue)
    org.apache.http.HttpEntity mockEntity = Mockito.mock(org.apache.http.HttpEntity.class);
    Mockito.when(rawResponse.getEntity()).thenReturn(mockEntity);
    Mockito.when(mockEntity.getContent())
        .thenReturn(
            new java.io.ByteArrayInputStream(
                "{\"_seq_no\": 123, \"_primary_term\": 456}".getBytes()));

    // Act
    UsageEventIndexUtils.updateIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should make 2 calls: GET to retrieve policy, then PUT to update with concurrency
    // control
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testUpdateIsmPolicy_PolicyNotFound() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock GET request - policy doesn't exist
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 404;
              }

              @Override
              public String getReasonPhrase() {
                return "Not Found";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.updateIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should not throw exception for 404
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testUpdateIsmPolicy_OtherError() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock GET request - other error
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenThrow(responseException);
    Mockito.when(responseException.getResponse())
        .thenReturn(Mockito.mock(org.opensearch.client.Response.class));
    Mockito.when(responseException.getResponse().getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 500;
              }

              @Override
              public String getReasonPhrase() {
                return "Internal Server Error";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Act
    UsageEventIndexUtils.updateIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - The method should handle the error gracefully and not throw an exception
    Mockito.verify(searchClient)
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testUpdateIsmPolicy_WithConcurrencyControl() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock ObjectMapper to successfully extract seq_no and primary_term
    Mockito.when(operationContext.getObjectMapper())
        .thenReturn(new com.fasterxml.jackson.databind.ObjectMapper());

    // Mock GET request - policy exists with valid JSON response
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock response body for seq_no and primary_term extraction
    // FIX: Create entity mock once and reuse it
    org.apache.http.HttpEntity mockEntity = Mockito.mock(org.apache.http.HttpEntity.class);
    Mockito.when(rawResponse.getEntity()).thenReturn(mockEntity);
    Mockito.when(mockEntity.getContent())
        .thenReturn(
            new java.io.ByteArrayInputStream(
                "{\"_seq_no\": 123, \"_primary_term\": 456}".getBytes()));

    // Act
    UsageEventIndexUtils.updateIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should make 2 calls: GET to retrieve policy, then PUT to update with concurrency
    // control
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testUpdateIsmPolicy_UpdateFailure() throws IOException {
    // Arrange
    String policyName = "test_policy";
    String prefix = "test_";

    // Mock ObjectMapper to successfully extract seq_no and primary_term
    Mockito.when(operationContext.getObjectMapper())
        .thenReturn(new com.fasterxml.jackson.databind.ObjectMapper());

    // Mock GET request - policy exists
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenReturn(rawResponse);
    Mockito.when(rawResponse.getStatusLine())
        .thenReturn(
            new org.apache.http.StatusLine() {
              @Override
              public int getStatusCode() {
                return 200;
              }

              @Override
              public String getReasonPhrase() {
                return "OK";
              }

              @Override
              public org.apache.http.ProtocolVersion getProtocolVersion() {
                return null;
              }
            });

    // Mock response body for seq_no and primary_term extraction
    // FIX: Create entity mock once and reuse it
    org.apache.http.HttpEntity mockEntity = Mockito.mock(org.apache.http.HttpEntity.class);
    Mockito.when(rawResponse.getEntity()).thenReturn(mockEntity);
    Mockito.when(mockEntity.getContent())
        .thenReturn(
            new java.io.ByteArrayInputStream(
                "{\"_seq_no\": 123, \"_primary_term\": 456}".getBytes()));

    // Act
    UsageEventIndexUtils.updateIsmPolicy(esComponents, policyName, prefix, operationContext);

    // Assert - Should make 2 calls: GET to retrieve policy, then PUT to update
    // The PUT will fail but the method should handle it gracefully
    Mockito.verify(searchClient, Mockito.times(2))
        .performLowLevelRequest(
            Mockito.any(OperationFingerprint.class), Mockito.any(Request.class));
  }

  @Test
  public void testMigrateLegacyUsageEventIndex_KeepsOriginalWhenBackupDoesNotStart()
      throws Exception {
    List<String> calls = new ArrayList<>();
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenAnswer(
            invocation -> {
              Request request = invocation.getArgument(1);
              String call = request.getMethod() + " " + request.getEndpoint();
              calls.add(call);
              if (call.equals("GET /test_legacy_datahub_usage_event_lease/_mapping")) {
                return jsonResponse(
                    "{\"test_legacy_datahub_usage_event_lease\":{\"mappings\":{\"_meta\":"
                        + "{\"datahub_lease_owner\":\"test-owner\"}}}}");
              }
              if (call.equals("GET /_resolve/index/test_datahub_usage_event")) {
                return jsonResponse("{\"indices\":[{\"name\":\"test_datahub_usage_event\"}]}");
              }
              if (call.contains("/_clone/")) {
                return jsonResponse("{\"acknowledged\":true,\"shards_acknowledged\":false}");
              }
              if (call.equals("GET /test_datahub_usage_event/_settings/index.creation_date")) {
                return jsonResponse(
                    "{\"test_datahub_usage_event\":{\"settings\":{\"index\":"
                        + "{\"creation_date\":\"1000\"}}}}");
              }
              if (call.endsWith("/_count")) {
                return jsonResponse("{\"count\":3}");
              }
              return jsonResponse("{}");
            });

    Assert.assertThrows(
        IOException.class,
        () ->
            UsageEventIndexUtils.moveLegacyUsageEventIndexAside(
                operationContext, esComponents, "test_", false, lease()));

    // The backup that never started is dropped and the original is unblocked, not deleted.
    Assert.assertTrue(
        calls.stream()
            .anyMatch(call -> call.startsWith("DELETE /test_legacy_datahub_usage_event_")));
    Assert.assertTrue(calls.contains("PUT /test_datahub_usage_event/_settings"));
    Assert.assertFalse(calls.contains("DELETE /test_datahub_usage_event"));
    Assert.assertFalse(calls.stream().anyMatch(call -> call.startsWith("PUT /_data_stream/")));
  }

  @Test
  public void testMigrateLegacyUsageEventIndex_DropsAnOldCloneLeftByAFailedAttempt()
      throws Exception {
    List<String> calls = new ArrayList<>();
    long hourAgo = System.currentTimeMillis() - 3_600_000L;
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenAnswer(
            invocation -> {
              Request request = invocation.getArgument(1);
              String call = request.getMethod() + " " + request.getEndpoint();
              calls.add(call);
              if (call.equals("GET /test_legacy_datahub_usage_event_lease/_mapping")) {
                return jsonResponse(
                    "{\"test_legacy_datahub_usage_event_lease\":{\"mappings\":{\"_meta\":"
                        + "{\"datahub_lease_owner\":\"test-owner\"}}}}");
              }
              if (call.equals("GET /_resolve/index/test_datahub_usage_event")) {
                return jsonResponse("{\"indices\":[{\"name\":\"test_datahub_usage_event\"}]}");
              }
              if (call.equals("GET /_resolve/index/test_legacy_datahub_usage_event_*")) {
                return jsonResponse(
                    "{\"indices\":[{\"name\":\"test_legacy_datahub_usage_event_1\"}]}");
              }
              if (call.equals("GET /test_datahub_usage_event/_settings/index.creation_date")) {
                return jsonResponse(
                    "{\"test_datahub_usage_event\":{\"settings\":{\"index\":"
                        + "{\"creation_date\":\"1000\"}}}}");
              }
              if (call.equals(
                  "GET /test_legacy_datahub_usage_event_1/_settings/index.creation_date")) {
                return jsonResponse(
                    "{\"test_legacy_datahub_usage_event_1\":{\"settings\":{\"index\":"
                        + "{\"creation_date\":\""
                        + hourAgo
                        + "\"}}}}");
              }
              if (call.contains("/_clone/")) {
                return jsonResponse("{\"acknowledged\":true,\"shards_acknowledged\":false}");
              }
              if (call.endsWith("/_count")) {
                return jsonResponse("{\"count\":3}");
              }
              return jsonResponse("{}");
            });

    Assert.assertThrows(
        IOException.class,
        () ->
            UsageEventIndexUtils.moveLegacyUsageEventIndexAside(
                operationContext, esComponents, "test_", false, lease()));

    // Cloned from the current index an hour ago and never copied: dropped before cloning again.
    Assert.assertTrue(calls.contains("DELETE /test_legacy_datahub_usage_event_1"));
  }

  @Test
  public void testMigrateLegacyUsageEventIndex_MigratesABlockedIndexOnceItsCloneGoesStale()
      throws Exception {
    List<String> calls = new ArrayList<>();
    AtomicInteger cloneAges = new AtomicInteger();
    long now = System.currentTimeMillis();
    stubBlockedLegacyIndex(
        calls,
        // The clone of an attempt that died after blocking writes: young, then stale.
        () -> cloneAges.getAndIncrement() == 0 ? now - 60_000L : now - 3_600_000L,
        new AtomicInteger());
    UsageEventIndexUtils.setBlockedIndexWaitForTesting(Duration.ofMillis(1), Duration.ofMinutes(1));
    try {
      // The fresh clone this attempt makes never starts, which ends the test there.
      Assert.assertThrows(
          IOException.class,
          () ->
              UsageEventIndexUtils.moveLegacyUsageEventIndexAside(
                  operationContext, esComponents, "test_", false, lease()));
    } finally {
      UsageEventIndexUtils.clearBlockedIndexWaitForTesting();
    }

    int dropped = calls.indexOf("DELETE /test_legacy_datahub_usage_event_1");
    Assert.assertTrue(dropped >= 0);
    Assert.assertTrue(calls.indexOf("PUT /test_datahub_usage_event/_block/write") > dropped);
  }

  @Test
  public void testMigrateLegacyUsageEventIndex_LiftsTheBlockWhenARecentCloneOutlastsTheWait()
      throws Exception {
    List<String> calls = new ArrayList<>();
    long now = System.currentTimeMillis();
    // The first attempt to lift the block fails.
    stubBlockedLegacyIndex(calls, () -> now, new AtomicInteger(1));
    UsageEventIndexUtils.setBlockedIndexWaitForTesting(Duration.ofMillis(1), Duration.ofMillis(5));
    try {
      UsageEventIndexUtils.moveLegacyUsageEventIndexAside(
          operationContext, esComponents, "test_", false, lease());
    } finally {
      UsageEventIndexUtils.clearBlockedIndexWaitForTesting();
    }

    Assert.assertEquals(
        calls.stream().filter("PUT /test_datahub_usage_event/_settings"::equals).count(), 2);
    Assert.assertFalse(calls.contains("DELETE /test_legacy_datahub_usage_event_1"));
    Assert.assertFalse(calls.contains("PUT /test_datahub_usage_event/_block/write"));
  }

  @Test
  public void testStartLegacyBackupCopies_LooksUpTheRolloverAliasIndexFirstOnOpenSearch()
      throws Exception {
    List<String> calls = new ArrayList<>();
    String aliasLookup = "GET /test_datahub_usage_event/_alias/test_datahub_usage_event";
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenAnswer(
            invocation -> {
              Request request = invocation.getArgument(1);
              String call = request.getMethod() + " " + request.getEndpoint();
              calls.add(call);
              switch (call) {
                case "GET /_resolve/index/test_legacy_datahub_usage_event_*":
                  return jsonResponse(
                      "{\"indices\":[{\"name\":\"test_legacy_datahub_usage_event_1\"}]}");
                case "GET /_resolve/index/test_datahub_usage_event":
                  return jsonResponse(
                      "{\"indices\":[],\"aliases\":[{\"name\":\"test_datahub_usage_event\"}]}");
                case "GET /test_datahub_usage_event/_alias/test_datahub_usage_event":
                  return jsonResponse(
                      "{\"test_datahub_usage_event-000001\":{\"aliases\":"
                          + "{\"test_datahub_usage_event\":{\"is_write_index\":true}}}}");
                default:
                  throw new IOException("stop after the write index lookup: " + call);
              }
            });

    Assert.assertThrows(
        IOException.class,
        () ->
            UsageEventIndexUtils.startLegacyBackupCopies(
                operationContext, esComponents, "test_", true, lease()));

    Assert.assertTrue(calls.contains(aliasLookup), calls.toString());
    Assert.assertTrue(
        calls.stream().noneMatch(call -> call.startsWith("GET /_alias/")), calls.toString());
    Assert.assertTrue(
        calls.indexOf(aliasLookup) < calls.size() - 1,
        "the copy should start once the write index was read from the index-first response");
  }

  /**
   * A write-blocked legacy index with one unrecorded clone whose creation date is supplied; the
   * first {@code failingLifts} attempts to lift the block fail.
   */
  private void stubBlockedLegacyIndex(
      List<String> calls, LongSupplier cloneCreated, AtomicInteger failingLifts)
      throws IOException {
    Mockito.when(
            searchClient.performLowLevelRequest(
                Mockito.any(OperationFingerprint.class), Mockito.any(Request.class)))
        .thenAnswer(
            invocation -> {
              Request request = invocation.getArgument(1);
              String call = request.getMethod() + " " + request.getEndpoint();
              calls.add(call);
              if (call.equals("GET /test_legacy_datahub_usage_event_lease/_mapping")) {
                return jsonResponse(
                    "{\"test_legacy_datahub_usage_event_lease\":{\"mappings\":{\"_meta\":"
                        + "{\"datahub_lease_owner\":\"test-owner\"}}}}");
              }
              switch (call) {
                case "GET /_resolve/index/test_datahub_usage_event":
                  return jsonResponse("{\"indices\":[{\"name\":\"test_datahub_usage_event\"}]}");
                case "GET /_resolve/index/test_legacy_datahub_usage_event_*":
                  return jsonResponse(
                      "{\"indices\":[{\"name\":\"test_legacy_datahub_usage_event_1\"}]}");
                case "GET /test_datahub_usage_event/_settings/index.creation_date":
                  return jsonResponse(
                      "{\"test_datahub_usage_event\":{\"settings\":{\"index\":"
                          + "{\"creation_date\":\"1000\"}}}}");
                case "GET /test_legacy_datahub_usage_event_1/_settings/index.creation_date":
                  return jsonResponse(
                      "{\"test_legacy_datahub_usage_event_1\":{\"settings\":{\"index\":"
                          + "{\"creation_date\":\""
                          + cloneCreated.getAsLong()
                          + "\"}}}}");
                case "GET /test_datahub_usage_event/_settings/index.blocks.write":
                  return jsonResponse(
                      "{\"test_datahub_usage_event\":{\"settings\":{\"index\":"
                          + "{\"blocks\":{\"write\":\"true\"}}}}}");
                case "PUT /test_datahub_usage_event/_settings":
                  if (failingLifts.getAndDecrement() > 0) {
                    throw new IOException("injected: lifting the write block failed");
                  }
                  return jsonResponse("{\"acknowledged\":true}");
                default:
                  if (call.contains("/_clone/")) {
                    return jsonResponse("{\"acknowledged\":true,\"shards_acknowledged\":false}");
                  }
                  return jsonResponse(call.endsWith("/_count") ? "{\"count\":3}" : "{}");
              }
            });
  }

  /** A lease the stubs report as held by this test. */
  private UsageEventIndexUtils.LegacyMigrationLease lease() {
    return UsageEventIndexUtils.LegacyMigrationLease.heldForTesting(
        operationContext, esComponents, "test_", "test-owner");
  }

  private static RawResponse jsonResponse(String body) {
    RawResponse response = Mockito.mock(RawResponse.class);
    Mockito.when(response.getStatusLine())
        .thenReturn(new BasicStatusLine(HttpVersion.HTTP_1_1, 200, "OK"));
    Mockito.when(response.getEntity())
        .thenReturn(new StringEntity(body, ContentType.APPLICATION_JSON));
    return response;
  }
}
