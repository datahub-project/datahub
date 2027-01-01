package com.datahub.gms.servlet;

import static com.linkedin.metadata.Constants.ANONYMOUS_ACTOR_ID;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.datahub.graphql.featureflags.FeatureFlags;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.micrometer.core.instrument.Clock;
import jakarta.servlet.ServletContext;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.reflect.Field;
import java.util.Collections;
import org.mockito.Answers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.testng.AbstractTestNGSpringContextTests;
import org.springframework.web.context.WebApplicationContext;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

@SpringBootTest(
    classes = ConfigServletTestContext.class,
    properties = {
      "spring.main.allow-bean-definition-overriding=true",
      // Single-node Hazelcast even where DNS resolves the default discovery name.
      "searchService.cache.hazelcast.serviceName=localhost"
    })
public class ConfigServletTest extends AbstractTestNGSpringContextTests {
  @Autowired
  @Qualifier("systemOperationContext")
  private OperationContext operationContext;

  @Autowired private WebApplicationContext webApplicationContext;

  @MockitoBean public Clock clock;
  @MockitoBean public SystemTelemetryContext systemTelemetryContext;

  @MockitoBean(name = "searchClientShim", answers = Answers.RETURNS_MOCKS)
  SearchClientShim<?> searchClientShim;

  @Mock private ServletContext servletContext;
  @Mock private HttpServletRequest request;
  @Mock private HttpServletResponse response;
  @Mock private GraphService graphService;

  private Config configServlet;
  private StringWriter responseWriter;

  @BeforeTest
  public void disableAssert() {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
  }

  @BeforeMethod
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this);

    // Setup mocks
    when(servletContext.getAttribute(WebApplicationContext.ROOT_WEB_APPLICATION_CONTEXT_ATTRIBUTE))
        .thenReturn(webApplicationContext);

    // Setup response writer
    responseWriter = new StringWriter();
    PrintWriter printWriter = new PrintWriter(responseWriter);
    when(response.getWriter()).thenReturn(printWriter);

    // Create servlet and set context
    configServlet = new Config();
    when(request.getServletContext()).thenReturn(servletContext);
  }

  @AfterMethod
  public void cleanup() {
    // Always clean up authentication context after each test
    AuthenticationContext.remove();
  }

  @Test
  public void testDoGet_FirstRequest() throws Exception {
    // First request should always update the configuration
    configServlet.doGet(request, response);

    // Verify response
    verify(response).setContentType("application/json");
    verify(response).setStatus(HttpServletResponse.SC_OK);

    // Parse response JSON
    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    // Validate configuration contents
    assertNotNull(config);
    assertTrue(config.path("statefulIngestionCapable").asBoolean());
    assertTrue(config.path("supportsImpactAnalysis").asBoolean());
    assertEquals(config.path("datahub").path("serverType").asText(), "prod");
  }

  @Test
  public void testDoGet_SerializationError() throws Exception {
    Config errorServlet = new Config();

    // Create a mock ObjectMapper that will throw a runtime exception
    ObjectMapper failingMapper = Mockito.mock(ObjectMapper.class);

    // Use reflection to set the ObjectMapper
    Field objectMapperField = Config.class.getDeclaredField("objectMapper");
    objectMapperField.setAccessible(true);
    objectMapperField.set(errorServlet, failingMapper);

    // Prepare the response mocking
    PrintWriter mockWriter = Mockito.mock(PrintWriter.class);
    Mockito.when(response.getWriter()).thenReturn(mockWriter);

    // Simulate a serialization error
    Mockito.when(failingMapper.writerWithDefaultPrettyPrinter())
        .thenThrow(new RuntimeException("Serialization error"));

    try {
      // Invoke the method
      errorServlet.doGet(request, response);

      // Verify method calls
      verify(response).setContentType("application/json");
      verify(response).setStatus(HttpServletResponse.SC_INTERNAL_SERVER_ERROR);
    } catch (Exception e) {
      fail("Should not throw an exception", e);
    }
  }

  // =================================
  // Progressive Disclosure Tests (NEW)
  // =================================

  @Test
  public void testProgressiveDisclosure_AuthenticatedUser() throws Exception {
    // Setup authenticated user context
    Actor actor = new Actor(ActorType.USER, "testuser");
    Authentication authentication =
        new Authentication(actor, "credentials", Collections.emptyMap());
    AuthenticationContext.setAuthentication(authentication);

    // Mock verbose parameter
    when(request.getParameter("verbose")).thenReturn("true");

    // Execute request
    configServlet.doGet(request, response);

    // Verify response
    verify(response).setContentType("application/json");
    verify(response).setStatus(HttpServletResponse.SC_OK);

    // Parse response and check userType
    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    assertNotNull(config);
    assertEquals(
        config.path("userType").asText(), "user", "Authenticated user should have userType 'user'");
  }

  @Test
  public void testProgressiveDisclosure_AnonymousUser() throws Exception {
    // Setup anonymous user context
    Actor anonymousActor = new Actor(ActorType.USER, ANONYMOUS_ACTOR_ID);
    Authentication anonymousAuth = new Authentication(anonymousActor, "", Collections.emptyMap());
    AuthenticationContext.setAuthentication(anonymousAuth);

    // Mock verbose parameter
    when(request.getParameter("verbose")).thenReturn("true");

    // Execute request
    configServlet.doGet(request, response);

    // Verify response
    verify(response).setContentType("application/json");
    verify(response).setStatus(HttpServletResponse.SC_OK);

    // Parse response and check userType
    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    assertNotNull(config);
    assertEquals(
        config.path("userType").asText(),
        "anonymous",
        "Anonymous user should have userType 'anonymous'");
  }

  @Test
  public void testProgressiveDisclosure_NoAuthenticationContext() throws Exception {
    // No authentication context set (null)
    // AuthenticationContext.getAuthentication() will return null

    // Mock verbose parameter
    when(request.getParameter("verbose")).thenReturn("true");

    // Execute request
    configServlet.doGet(request, response);

    // Verify response
    verify(response).setContentType("application/json");
    verify(response).setStatus(HttpServletResponse.SC_OK);

    // Parse response and check userType
    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    assertNotNull(config);
    assertEquals(
        config.path("userType").asText(),
        "anonymous",
        "No authentication context should default to userType 'anonymous'");
  }

  @Test
  public void testProgressiveDisclosure_ConfigContainsUserType() throws Exception {
    // Test that the userType property is present in verbose response
    // Mock verbose parameter
    when(request.getParameter("verbose")).thenReturn("true");

    configServlet.doGet(request, response);

    // Parse response
    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    assertNotNull(config);
    assertTrue(config.has("userType"), "Verbose response should contain 'userType' property");
    assertNotNull(config.path("userType"), "userType should not be null");
    assertTrue(config.path("userType").isTextual(), "userType should be a string");
  }

  @Test
  public void testBackwardCompatibility_NoUserTypeWithoutVerbose() throws Exception {
    // Test that userType is NOT included without verbose parameter (backward compatibility)
    // Don't mock verbose parameter - it should return null by default

    configServlet.doGet(request, response);

    // Parse response
    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    assertNotNull(config);
    // Verify userType is NOT present without verbose=true
    assertTrue(
        !config.has("userType"),
        "Response should NOT contain 'userType' without verbose=true (backward compatibility)");

    // Verify other config fields are still present
    assertTrue(config.path("noCode").asBoolean());
    assertTrue(config.path("retention").asBoolean());
    assertTrue(config.path("statefulIngestionCapable").asBoolean());
    assertTrue(config.path("patchCapable").asBoolean());
  }

  // =================================
  // Cache Behavior Tests
  // =================================

  @Test
  public void testCacheBehavior_SecondRequestUsesCache() throws Exception {
    // First request
    configServlet.doGet(request, response);
    String firstResponse = responseWriter.toString();

    // Reset response writer for second request
    responseWriter = new StringWriter();
    PrintWriter printWriter = new PrintWriter(responseWriter);
    when(response.getWriter()).thenReturn(printWriter);

    // Second request immediately after (should use cache)
    configServlet.doGet(request, response);
    String secondResponse = responseWriter.toString();

    // Both responses should be identical (using cached config)
    assertEquals(
        firstResponse,
        secondResponse,
        "Second request should return identical response from cache");
  }

  // =================================
  // Configuration Content Tests
  // =================================

  @Test
  public void testDoGet_ConfigurationStructure() throws Exception {
    // Mock verbose parameter to include userType
    when(request.getParameter("verbose")).thenReturn("true");

    configServlet.doGet(request, response);

    // Parse response JSON
    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    // Validate complete configuration structure
    assertNotNull(config);

    // Base config properties
    assertTrue(config.path("noCode").asBoolean());
    assertTrue(config.path("retention").asBoolean());
    assertTrue(config.path("statefulIngestionCapable").asBoolean());
    assertTrue(config.path("patchCapable").asBoolean());
    assertNotNull(config.path("timeZone").asText());

    // Progressive disclosure
    assertTrue(config.has("userType"));

    // Datahub section
    assertTrue(config.has("datahub"));
    JsonNode datahubConfig = config.path("datahub");
    assertEquals(datahubConfig.path("serverType").asText(), "prod");
    assertNotNull(datahubConfig.path("serverEnv"));

    // Authentication section: whether auth is on, and nothing else about it
    assertTrue(config.has("authentication"));
    JsonNode authenticationConfig = config.path("authentication");
    boolean authEnabled =
        webApplicationContext
            .getBean("configurationProvider", ConfigurationProvider.class)
            .getAuthentication()
            .isEnabled();
    assertEquals(authenticationConfig.path("enabled").asBoolean(!authEnabled), authEnabled);
    assertEquals(authenticationConfig.size(), 1);

    // MCP server section: whether the built-in MCP server is on, nothing else
    JsonNode mcpServerConfig = config.path("mcpServer");
    boolean mcpServerEnabled =
        webApplicationContext
            .getBean("configurationProvider", ConfigurationProvider.class)
            .getFeatureFlags()
            .isMcpServerEnabled();
    assertEquals(mcpServerConfig.path("enabled").asBoolean(!mcpServerEnabled), mcpServerEnabled);
    assertEquals(mcpServerConfig.size(), 1);

    // Entity versioning section: whether the flag is on, nothing else
    JsonNode entityVersioningConfig = config.path("entityVersioning");
    boolean entityVersioningEnabled =
        webApplicationContext
            .getBean("configurationProvider", ConfigurationProvider.class)
            .getFeatureFlags()
            .isEntityVersioning();
    assertEquals(
        entityVersioningConfig.path("enabled").asBoolean(!entityVersioningEnabled),
        entityVersioningEnabled);
    assertEquals(entityVersioningConfig.size(), 1);

    // Telemetry section
    assertTrue(config.has("telemetry"));
    JsonNode telemetryConfig = config.path("telemetry");
    assertTrue(telemetryConfig.has("enabledCli"));
    assertTrue(telemetryConfig.has("enabledIngestion"));

    // Managed ingestion section
    assertTrue(config.has("managedIngestion"));
    JsonNode ingestionConfig = config.path("managedIngestion");
    assertTrue(ingestionConfig.has("enabled"));
    assertTrue(ingestionConfig.has("defaultCliVersion"));

    // Versions section
    assertTrue(config.has("versions"));
    JsonNode versionsConfig = config.path("versions");
    assertTrue(versionsConfig.has("acryldata/datahub"));

    // Models section (plugin models)
    assertTrue(config.has("models"));

    // Impact analysis support
    assertTrue(config.has("supportsImpactAnalysis"));

    // Dataset URN name casing
    assertTrue(config.has("datasetUrnNameCasing"));
  }

  @Test
  public void testDoGet_EntityVersioningFollowsFeatureFlag() throws Exception {
    FeatureFlags featureFlags =
        webApplicationContext
            .getBean("configurationProvider", ConfigurationProvider.class)
            .getFeatureFlags();
    boolean original = featureFlags.isEntityVersioning();
    try {
      for (boolean enabled : new boolean[] {true, false}) {
        featureFlags.setEntityVersioning(enabled);
        StringWriter writer = new StringWriter();
        when(response.getWriter()).thenReturn(new PrintWriter(writer));

        // A new servlet each time, so the 60 s cache doesn't hide the flag change
        new Config().doGet(request, response);

        JsonNode config =
            operationContext.getObjectMapper().readValue(writer.toString(), JsonNode.class);
        assertEquals(config.path("entityVersioning").path("enabled").asBoolean(!enabled), enabled);
      }
    } finally {
      featureFlags.setEntityVersioning(original);
    }
  }

  // =================================
  // pgQueue Config Exposure Tests
  // =================================

  @Test
  public void testDoGet_PgQueueDisabled_NoPgQueueSection() throws Exception {
    configServlet.doGet(request, response);

    String responseContent = responseWriter.toString();
    JsonNode config = operationContext.getObjectMapper().readValue(responseContent, JsonNode.class);

    assertNotNull(config);
    assertTrue(
        !config.has("pgQueue") || config.path("pgQueue").isMissingNode(),
        "pgQueue section should not be present when pgQueue is disabled");
  }
}
