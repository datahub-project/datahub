package datahub.client.rest;

import static com.linkedin.metadata.Constants.*;
import static org.mockserver.model.HttpRequest.*;

import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.dataset.DatasetProperties;
import datahub.client.Callback;
import datahub.client.MetadataWriteResponse;
import datahub.event.MetadataChangeProposalWrapper;
import datahub.server.TestDataHubServer;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import javax.net.ssl.SSLHandshakeException;
import org.apache.hc.client5.http.async.methods.SimpleHttpRequest;
import org.apache.hc.client5.http.async.methods.SimpleHttpResponse;
import org.apache.hc.core5.http.Method;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.junit.MockitoJUnitRunner;
import org.mockserver.matchers.Times;
import org.mockserver.model.HttpError;
import org.mockserver.model.HttpRequest;
import org.mockserver.model.HttpResponse;
import org.mockserver.model.HttpStatusCode;
import org.mockserver.model.RequestDefinition;
import org.mockserver.verify.VerificationTimes;

@RunWith(MockitoJUnitRunner.class)
public class RestEmitterTest {

  @Test
  public void testConditionalGetSendsTheEtagAndReadsANotModified() throws Exception {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    testDataHubServer
        .getMockServer()
        .when(request().withMethod("GET").withPath("/things").withHeader("If-None-Match", "\"v1\""))
        .respond(HttpResponse.response().withStatusCode(304).withHeader("ETag", "\"v1\""));
    testDataHubServer
        .getMockServer()
        .when(request().withMethod("GET").withPath("/things"))
        .respond(
            HttpResponse.response()
                .withStatusCode(200)
                .withHeader("ETag", "\"v1\"")
                .withBody("{\"a\":1}"));
    RestEmitter emitter =
        RestEmitter.create(b -> b.server("http://localhost:" + port + "/").token("secret"));

    RestEmitter.ConditionalGetResponse first = emitter.conditionalGet("/things", null, 5_000, 4096);
    RestEmitter.ConditionalGetResponse second =
        emitter.conditionalGet("/things", first.etag(), 5_000, 4096);

    Assert.assertEquals(200, first.status());
    Assert.assertEquals("{\"a\":1}", first.body());
    Assert.assertEquals("\"v1\"", first.etag());
    Assert.assertEquals(304, second.status());
    Assert.assertNull(second.body());
    testDataHubServer
        .getMockServer()
        .verify(
            request().withPath("/things").withHeader("Authorization", "Bearer secret"),
            VerificationTimes.exactly(2));
    emitter.close();
  }

  @Test
  public void testConditionalGetRefusesABodyOverItsLimit() throws Exception {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    testDataHubServer
        .getMockServer()
        .when(request().withMethod("GET").withPath("/things"))
        .respond(HttpResponse.response().withStatusCode(200).withBody("x".repeat(2048)));
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    Assert.assertThrows(
        ExecutionException.class, () -> emitter.conditionalGet("/things", null, 5_000, 1024));
    Assert.assertEquals(2048, emitter.conditionalGet("/things", null, 5_000, 4096).body().length());
    emitter.close();
  }

  @Test
  public void testAnInterruptedConditionalGetDropsItsRequest() throws Exception {
    Thread caller = Thread.currentThread();
    ExecutorService server = Executors.newSingleThreadExecutor();
    try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
        RestEmitter emitter =
            RestEmitter.create(b -> b.server("http://127.0.0.1:" + listener.getLocalPort()))) {
      // Takes the request, never answers it, and waits for the client to hang up.
      Future<Boolean> hungUp =
          server.submit(
              () -> {
                try (Socket connection = listener.accept()) {
                  connection.setSoTimeout(5_000);
                  BufferedReader request =
                      new BufferedReader(
                          new InputStreamReader(
                              connection.getInputStream(), StandardCharsets.UTF_8));
                  while (!request.readLine().isEmpty()) {}
                  caller.interrupt();
                  return request.read() == -1;
                } catch (SocketTimeoutException e) {
                  return false;
                } catch (SocketException e) {
                  // The client dropped the connection with a reset rather than closing it.
                  return true;
                }
              });

      Assert.assertThrows(
          InterruptedException.class, () -> emitter.conditionalGet("/things", null, 30_000, 4096));
      Assert.assertTrue("the request was left running", hungUp.get(10, TimeUnit.SECONDS));
    } finally {
      server.shutdownNow();
    }
  }

  @Test
  public void testConditionalGetReturnsAnErrorBody() throws Exception {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    testDataHubServer
        .getMockServer()
        .when(request().withMethod("GET").withPath("/things"))
        .respond(HttpResponse.response().withStatusCode(403).withBody("{\"error\":\"denied\"}"));
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    RestEmitter.ConditionalGetResponse response =
        emitter.conditionalGet("/things", null, 5_000, 4096);

    Assert.assertEquals(403, response.status());
    Assert.assertEquals("{\"error\":\"denied\"}", response.body());
    emitter.close();
  }

  @Test
  public void testPost()
      throws URISyntaxException, IOException, ExecutionException, InterruptedException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    MetadataChangeProposalWrapper mcp =
        getMetadataChangeProposalWrapper(
            "Test Dataset", "urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)");
    Future<MetadataWriteResponse> future = emitter.emit(mcp, null);
    MetadataWriteResponse response = future.get();
    String expectedContent =
        "{\"proposal\":{\"aspectName\":\"datasetProperties\","
            + "\"entityUrn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)\","
            + "\"entityType\":\"dataset\",\"changeType\":\"UPSERT\",\"aspect\":{\"contentType\":\"application/json\""
            + ",\"value\":\"{\\\"description\\\":\\\"Test Dataset\\\"}\"}}}";
    testDataHubServer
        .getMockServer()
        .verify(
            request().withHeader("X-RestLi-Protocol-Version", "2.0.0").withBody(expectedContent));
  }

  @Test
  public void testPostWithRetry()
      throws URISyntaxException, IOException, ExecutionException, InterruptedException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitterConfig config =
        RestEmitterConfig.builder()
            .server("http://localhost:" + port)
            .maxRetries(3)
            .retryIntervalSec(1)
            .build();
    RestEmitter emitter = new RestEmitter(config);

    MetadataChangeProposalWrapper mcp =
        getMetadataChangeProposalWrapper(
            "Test Dataset", "urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)");
    Future<MetadataWriteResponse> future = emitter.emit(mcp, null);
    MetadataWriteResponse response = future.get();
    String expectedContent =
        "{\"proposal\":{\"aspectName\":\"datasetProperties\","
            + "\"entityUrn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)\","
            + "\"entityType\":\"dataset\",\"changeType\":\"UPSERT\",\"aspect\":{\"contentType\":\"application/json\""
            + ",\"value\":\"{\\\"description\\\":\\\"Test Dataset\\\"}\"}}}";
    testDataHubServer
        .getMockServer()
        .verify(
            request().withHeader("X-RestLi-Protocol-Version", "2.0.0").withBody(expectedContent),
            VerificationTimes.exactly(1))
        .when(
            request()
                .withPath("/aspect")
                .withHeader("X-RestLi-Protocol-Version", "2.0.0")
                .withBody(expectedContent),
            Times.exactly(4))
        .respond(HttpResponse.response().withStatusCode(500).withBody("exception"));
  }

  @Test
  public void testExceptions()
      throws URISyntaxException, IOException, ExecutionException, InterruptedException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter =
        RestEmitter.create(
            b ->
                b.server("http://localhost:" + port)
                    .extraHeaders(Collections.singletonMap("Test-Header", "Test-Value")));

    MetadataChangeProposalWrapper mcp =
        getMetadataChangeProposalWrapper(
            "Test Dataset", "urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)");
    Future<MetadataWriteResponse> future = emitter.emit(mcp, null);
    MetadataWriteResponse response = future.get();
    String expectedContent =
        "{\"proposal\":{\"aspectName\":\"datasetProperties\","
            + "\"entityUrn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)\","
            + "\"entityType\":\"dataset\",\"changeType\":\"UPSERT\",\"aspect\":{\"contentType\":\"application/json\""
            + ",\"value\":\"{\\\"description\\\":\\\"Test Dataset\\\"}\"}}}";
    testDataHubServer
        .getMockServer()
        .when(request(), Times.once())
        .error(HttpError.error().withDropConnection(true));

    try {
      emitter.emit(mcp, null).get();
      Assert.fail("should not be here");
    } catch (ExecutionException e) {
      Assert.assertEquals(
          e.getMessage(),
          "org.apache.hc.core5.http.ConnectionClosedException: Connection closed by peer");
    }
  }

  @Test
  public void testExtraHeaders()
      throws URISyntaxException, IOException, ExecutionException, InterruptedException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter =
        RestEmitter.create(
            b ->
                b.server("http://localhost:" + port)
                    .extraHeaders(Collections.singletonMap("Test-Header", "Test-Value")));

    MetadataChangeProposalWrapper mcp =
        getMetadataChangeProposalWrapper(
            "Test Dataset", "urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)");
    Future<MetadataWriteResponse> future = emitter.emit(mcp, null);
    MetadataWriteResponse response = future.get();
    String expectedContent =
        "{\"proposal\":{\"aspectName\":\"datasetProperties\","
            + "\"entityUrn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar,PROD)\","
            + "\"entityType\":\"dataset\",\"changeType\":\"UPSERT\",\"aspect\":{\"contentType\":\"application/json\""
            + ",\"value\":\"{\\\"description\\\":\\\"Test Dataset\\\"}\"}}}";
    testDataHubServer
        .getMockServer()
        .verify(
            request()
                .withHeader("Test-Header", "Test-Value")
                .withHeader("X-RestLi-Protocol-Version", "2.0.0")
                .withBody(expectedContent));
  }

  @Test
  public void mockServerTest() throws InterruptedException, ExecutionException, IOException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));
    Assert.assertTrue(emitter.testConnection());
  }

  @Test
  public void multithreadedTestExecutors() throws Exception {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    testDataHubServer
        .getMockServer()
        .when(
            request()
                .withMethod("POST")
                .withPath("/aspects")
                .withQueryStringParameter("action", "ingestProposal")
                .withHeader("Content-type", "application/json"),
            Times.unlimited())
        .respond(HttpResponse.response().withStatusCode(200));
    ExecutorService executor = Executors.newFixedThreadPool(10);
    ArrayList<Future> results = new ArrayList();
    Random random = new Random();
    int testIteration = random.nextInt();
    int numRequests = 100;
    for (int i = 0; i < numRequests; ++i) {
      int finalI = i;
      results.add(
          executor.submit(
              () -> {
                try {
                  Thread.sleep(random.nextInt(100));
                  MetadataChangeProposalWrapper mcp =
                      getMetadataChangeProposalWrapper(
                          String.format("Test Dataset %d", testIteration),
                          String.format(
                              "urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar-%d,PROD)", finalI));
                  Future<MetadataWriteResponse> future = emitter.emit(mcp, null);
                  MetadataWriteResponse response = future.get();
                  Assert.assertTrue(response.isSuccess());
                } catch (Exception e) {
                  Assert.fail(e.getMessage());
                }
              }));
    }
    results.forEach(
        x -> {
          try {
            x.get();
          } catch (Exception e) {
            Assert.fail(e.getMessage());
          }
        });
    RequestDefinition[] recordedRequests =
        testDataHubServer
            .getMockServer()
            .retrieveRecordedRequests(request().withPath("/aspects").withMethod("POST"));
    Assert.assertEquals(100, recordedRequests.length);
    List<HttpRequest> requests =
        Arrays.stream(recordedRequests)
            .sequential()
            .filter(x -> x instanceof HttpRequest)
            .map(x -> (HttpRequest) x)
            .collect(Collectors.toList());
    ObjectMapper mapper = new ObjectMapper();
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    mapper
        .getFactory()
        .setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxSize).build());
    for (int i = 0; i < numRequests; ++i) {
      String expectedContent =
          String.format(
              "{\"proposal\":{\"aspectName\":\"datasetProperties\","
                  + "\"entityUrn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar-%d,PROD)\","
                  + "\"entityType\":\"dataset\",\"changeType\":\"UPSERT\",\"aspect\":{\"contentType\":\"application/json\""
                  + ",\"value\":\"{\\\"description\\\":\\\"Test Dataset %d\\\"}\"}}}",
              i, testIteration);

      Assert.assertEquals(
          requests.stream()
              .filter(
                  x -> {
                    String bodyString = "";
                    try {
                      bodyString =
                          mapper.writeValueAsString(
                              mapper.readValue(
                                  x.getBodyAsString().getBytes(StandardCharsets.UTF_8), Map.class));
                    } catch (IOException ioException) {
                      return false;
                    }
                    return bodyString.equals(expectedContent);
                  })
              .count(),
          1);
    }
  }

  private MetadataChangeProposalWrapper getMetadataChangeProposalWrapper(
      String description, String entityUrn) {
    return MetadataChangeProposalWrapper.builder()
        .entityType("dataset")
        .entityUrn(entityUrn)
        .upsert()
        .aspect(new DatasetProperties().setDescription(description))
        .build();
  }

  @Test
  public void multithreadedTestSingleThreadCaller() throws Exception {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    testDataHubServer
        .getMockServer()
        .when(
            request()
                .withMethod("POST")
                .withPath("/aspects")
                .withQueryStringParameter("action", "ingestProposal")
                .withHeader("Content-type", "application/json"),
            Times.unlimited())
        .respond(org.mockserver.model.HttpResponse.response().withStatusCode(200));
    ArrayList<Future> results = new ArrayList();
    Random random = new Random();
    int testIteration = random.nextInt();
    int numRequests = 100;
    for (int i = 0; i < numRequests; ++i) {
      MetadataChangeProposalWrapper mcp =
          getMetadataChangeProposalWrapper(
              String.format("Test Dataset %d", testIteration),
              String.format("urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar-%d,PROD)", i));
      Future<MetadataWriteResponse> future = emitter.emit(mcp, null);
      results.add(future);
    }
    results.forEach(
        x -> {
          try {
            x.get();
          } catch (Exception e) {
            Assert.fail(e.getMessage());
          }
        });
    RequestDefinition[] recordedRequests =
        testDataHubServer
            .getMockServer()
            .retrieveRecordedRequests(request().withPath("/aspects").withMethod("POST"));
    Assert.assertEquals(numRequests, recordedRequests.length);
    List<HttpRequest> requests =
        Arrays.stream(recordedRequests)
            .sequential()
            .filter(x -> x instanceof HttpRequest)
            .map(x -> (HttpRequest) x)
            .collect(Collectors.toList());
    ObjectMapper mapper = new ObjectMapper();
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    mapper
        .getFactory()
        .setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxSize).build());
    for (int i = 0; i < numRequests; ++i) {
      String expectedContent =
          String.format(
              "{\"proposal\":{\"aspectName\":\"datasetProperties\","
                  + "\"entityUrn\":\"urn:li:dataset:(urn:li:dataPlatform:hive,foo.bar-%d,PROD)\","
                  + "\"entityType\":\"dataset\",\"changeType\":\"UPSERT\",\"aspect\":{\"contentType\":\"application/json\""
                  + ",\"value\":\"{\\\"description\\\":\\\"Test Dataset %d\\\"}\"}}}",
              i, testIteration);

      Assert.assertEquals(
          requests.stream()
              .filter(
                  x -> {
                    String bodyString = "";
                    try {
                      bodyString =
                          mapper.writeValueAsString(
                              mapper.readValue(
                                  x.getBodyAsString().getBytes(StandardCharsets.UTF_8), Map.class));
                    } catch (IOException ioException) {
                      return false;
                    }
                    return bodyString.equals(expectedContent);
                  })
              .count(),
          1);
    }
  }

  @Test
  public void testCallback() throws Exception {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    testDataHubServer
        .getMockServer()
        .when(
            request()
                .withMethod("POST")
                .withPath("/aspects")
                .withQueryStringParameter("action", "ingestProposal")
                .withHeader("Content-type", "application/json"),
            Times.unlimited())
        .respond(
            org.mockserver.model.HttpResponse.response().withStatusCode(500).withBody("exception"));

    MetadataChangeProposalWrapper mcpw =
        getMetadataChangeProposalWrapper("Test Dataset", "urn:li:dataset:foo");
    AtomicReference<MetadataWriteResponse> callbackResponse = new AtomicReference<>();
    CountDownLatch latch = new CountDownLatch(1);
    Future<MetadataWriteResponse> future =
        emitter.emit(
            mcpw,
            new Callback() {
              @Override
              public void onCompletion(MetadataWriteResponse response) {
                callbackResponse.set(response);
                Assert.assertFalse(response.isSuccess());
                latch.countDown();
              }

              @Override
              public void onFailure(Throwable exception) {
                Assert.fail("Should not be called");
                latch.countDown();
              }
            });

    latch.await();
    Assert.assertEquals(callbackResponse.get(), future.get());
  }

  @Test
  public void testTimeoutOnGet() {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    testDataHubServer.getMockServer().reset();
    testDataHubServer
        .getMockServer()
        .when(
            request()
                .withMethod("POST")
                .withPath("/aspects")
                .withQueryStringParameter("action", "ingestProposal")
                .withHeader("Content-type", "application/json"),
            Times.once())
        .respond(
            org.mockserver.model.HttpResponse.response()
                .withStatusCode(200)
                .withDelay(TimeUnit.SECONDS, RestEmitterConfig.DEFAULT_READ_TIMEOUT_SEC + 3));

    MetadataChangeProposalWrapper mcpw =
        getMetadataChangeProposalWrapper("Test Dataset", "urn:li:dataset:foo");
    try {
      long startTime = System.currentTimeMillis();
      MetadataWriteResponse response = emitter.emit(mcpw, null).get();
      long duration = (long) ((System.currentTimeMillis() - startTime) / 1000.0);
      Assert.fail("Should not succeed with duration " + duration);
    } catch (Exception ioe) {
      Assert.assertTrue(ioe instanceof ExecutionException);
      Assert.assertTrue(((ExecutionException) ioe).getCause() instanceof SocketTimeoutException);
    }
  }

  @Test
  public void testTimeoutOnGetWithTimeout() {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));

    testDataHubServer.getMockServer().reset();
    testDataHubServer
        .getMockServer()
        .when(
            request()
                .withMethod("POST")
                .withPath("/aspects")
                .withQueryStringParameter("action", "ingestProposal")
                .withHeader("Content-type", "application/json"),
            Times.once())
        .respond(
            org.mockserver.model.HttpResponse.response()
                .withStatusCode(200)
                .withDelay(TimeUnit.SECONDS, RestEmitterConfig.DEFAULT_READ_TIMEOUT_SEC + 3));

    MetadataChangeProposalWrapper mcpw =
        getMetadataChangeProposalWrapper("Test Dataset", "urn:li:dataset:foo");
    try {
      long startTime = System.currentTimeMillis();
      MetadataWriteResponse response =
          emitter
              .emit(mcpw, null)
              .get(RestEmitterConfig.DEFAULT_READ_TIMEOUT_SEC - 3, TimeUnit.SECONDS);
      long duration = (long) ((System.currentTimeMillis() - startTime) / 1000.0);
      Assert.fail("Should not succeed with duration " + duration);
    } catch (Exception ioe) {
      Assert.assertTrue(ioe instanceof TimeoutException);
    }
  }

  @Test
  public void testClientIdentificationHeaders()
      throws IOException, ExecutionException, InterruptedException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    Integer port = testDataHubServer.getMockServer().getPort();
    RestEmitter emitter = RestEmitter.create(b -> b.server("http://localhost:" + port));
    testDataHubServer.getMockServer().reset();
    emitter.testConnection();
    Properties properties = new Properties();
    properties.load(emitter.getClass().getClassLoader().getResourceAsStream("client.properties"));
    Assert.assertNotNull(properties.getProperty("clientVersion"));
    String version = properties.getProperty("clientVersion");
    testDataHubServer
        .getMockServer()
        .verify(
            request("/config")
                .withHeader("User-Agent", "DataHub-RestClient/" + version)
                .withHeader(RestEmitterConfig.CLIENT_VERSION_HEADER, version));
  }

  @Test
  public void testDisableSslVerification()
      throws IOException, InterruptedException, ExecutionException, URISyntaxException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    testDataHubServer
        .getMockServer()
        .when(request().withMethod("GET").withPath("/tls"))
        .respond(HttpResponse.response().withStatusCode(HttpStatusCode.OK_200.code()));
    RestEmitter restEmitter =
        new RestEmitter(RestEmitterConfig.builder().disableSslVerification(true).build());
    final String hostWithSsl = "https://localhost:" + testDataHubServer.getPort() + "/tls";
    final SimpleHttpRequest request = SimpleHttpRequest.create(Method.GET, new URI(hostWithSsl));

    final SimpleHttpResponse response = restEmitter.getHttpClient().execute(request, null).get();
    restEmitter.close();
    Assert.assertEquals(HttpStatusCode.OK_200.code(), response.getCode());
  }

  @Test
  public void testSslVerificationException()
      throws IOException, InterruptedException, ExecutionException, URISyntaxException {
    TestDataHubServer testDataHubServer = new TestDataHubServer();
    testDataHubServer
        .getMockServer()
        .when(request().withMethod("GET").withPath("/tls"))
        .respond(HttpResponse.response().withStatusCode(HttpStatusCode.OK_200.code()));
    RestEmitter restEmitter =
        new RestEmitter(RestEmitterConfig.builder().disableSslVerification(false).build());
    final String hostWithSsl = "https://localhost:" + testDataHubServer.getPort() + "/tls";
    final SimpleHttpRequest request = SimpleHttpRequest.create(Method.GET, new URI(hostWithSsl));

    try {
      SimpleHttpResponse response = restEmitter.getHttpClient().execute(request, null).get();
      Assert.fail();
    } catch (Exception e) {
      Assert.assertTrue(e instanceof ExecutionException);
      Assert.assertTrue(((ExecutionException) e).getCause() instanceof SSLHandshakeException);
    }
    restEmitter.close();
  }
}
