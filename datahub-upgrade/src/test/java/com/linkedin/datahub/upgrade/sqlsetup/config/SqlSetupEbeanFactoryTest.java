package com.linkedin.datahub.upgrade.sqlsetup.config;

import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import io.ebean.Database;
import io.ebean.DatabaseFactory;
import io.ebean.config.DatabaseConfig;
import io.ebean.datasource.DataSourceConfig;
import java.util.HashMap;
import java.util.Map;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class SqlSetupEbeanFactoryTest {

  @Mock private DatabaseConfig mockDatabaseConfig;
  @Mock private DataSourceConfig mockDataSourceConfig;

  private SqlSetupEbeanFactory sqlSetupEbeanFactory;

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);
    sqlSetupEbeanFactory = new SqlSetupEbeanFactory();

    // Set up environment variables for testing
    System.setProperty("CREATE_DB", "true");
  }

  @AfterMethod
  public void tearDown() {
    System.clearProperty("CREATE_DB");
  }

  @Test
  public void testCreateServerWithMysqlAndCreateDb() {
    String originalUrl = "jdbc:mysql://localhost:3306/datahub";
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertCreatesServer(mockedStatic, originalUrl);

      // Verify that the URL was modified to remove database name
      verify(mockDataSourceConfig).url(contains("jdbc:mysql://localhost:3306/"));
    }
  }

  @Test
  public void testCreateServerWithMysqlAndNoCreateDb() {
    System.setProperty("CREATE_DB", "false");

    String originalUrl = "jdbc:mysql://localhost:3306/datahub";
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertCreatesServerWithSameUrl(mockedStatic, originalUrl);
    }
  }

  @Test
  public void testCreateServerWithPostgres() {
    String originalUrl = "jdbc:postgresql://localhost:5432/datahub";
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertCreatesServerWithSameUrl(mockedStatic, originalUrl);
    }
  }

  @Test
  public void testCreateServerDropsDefaultSocketTimeoutOnly() {
    Map<String, String> driverProperties =
        new HashMap<>(Map.of("socketTimeout", "3600000", "connectTimeout", "10000"));
    when(mockDataSourceConfig.getCustomProperties()).thenReturn(driverProperties);
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertCreatesServer(
          mockedStatic, "jdbc:mysql://localhost:3306/datahub?socketTimeout=7200000");
    }

    assertEquals(driverProperties, Map.of("connectTimeout", "10000"));
    verify(mockDataSourceConfig).url(contains("socketTimeout=7200000"));
  }

  @Test
  public void testCreateServerWithoutDriverProperties() {
    when(mockDataSourceConfig.getCustomProperties()).thenReturn(null);
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertCreatesServer(mockedStatic, "jdbc:mysql://localhost:3306/datahub");
    }
  }

  @Test
  public void testCreateServerWithException() {
    String originalUrl = "jdbc:mysql://localhost:3306/datahub";
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertConnectionFailureReported(mockedStatic, originalUrl);
    }
  }

  @Test
  public void testCreateServerWithDifferentUrls() {
    // Test various URL formats
    String[] testUrls = {
      "jdbc:mysql://localhost:3306/datahub",
      "jdbc:mysql://localhost/datahub",
      "jdbc:postgresql://localhost:5432/datahub",
      "jdbc:postgresql://localhost/datahub",
      "jdbc:mysql://user:pass@localhost:3306/datahub",
      "jdbc:postgresql://user:pass@localhost:5432/datahub"
    };

    for (String testUrl : testUrls) {
      try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
        assertCreatesServer(mockedStatic, testUrl);
      }
    }
  }

  @Test
  public void testCreateServerWithVariousUrlFormats() {
    String[] testUrls = {
      "jdbc:mysql://localhost:3306/datahub",
      "jdbc:mysql://localhost/datahub",
      "jdbc:mysql://user:pass@localhost:3306/datahub",
      "jdbc:mysql://user:pass@localhost/datahub",
      "jdbc:postgresql://localhost:5432/datahub",
      "jdbc:postgresql://localhost/datahub",
      "jdbc:postgresql://user:pass@localhost:5432/datahub",
      "jdbc:postgresql://user:pass@localhost/datahub",
      "jdbc:mysql://localhost:3306/datahub?useSSL=false",
      "jdbc:postgresql://localhost:5432/datahub?sslmode=require"
    };

    for (String testUrl : testUrls) {
      try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
        assertCreatesServer(mockedStatic, testUrl);
      }
    }
  }

  @Test
  public void testCreateServerWithCreateDbFalse() {
    System.setProperty("CREATE_DB", "false");

    String originalUrl = "jdbc:mysql://localhost:3306/datahub";
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertCreatesServerWithSameUrl(mockedStatic, originalUrl);
    }
  }

  @Test
  public void testCreateServerWithPostgresAlwaysKeepsOriginalUrl() {
    String originalUrl = "jdbc:postgresql://localhost:5432/datahub";
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertCreatesServerWithSameUrl(mockedStatic, originalUrl);
    }
  }

  @Test
  public void testCreateServerWithExceptionHandling() {
    String originalUrl = "jdbc:mysql://localhost:3306/datahub";
    try (var mockedStatic = mockStatic(DatabaseFactory.class)) {
      assertConnectionFailureReported(mockedStatic, originalUrl);
    }
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testCreateServerWithEmptyUrl() {
    when(mockDatabaseConfig.getDataSourceConfig()).thenReturn(mockDataSourceConfig);
    when(mockDataSourceConfig.getUrl()).thenReturn("");

    // This should throw an IllegalArgumentException because empty URLs are not valid
    sqlSetupEbeanFactory.createServer(mockDatabaseConfig);
  }

  @Test
  public void testCreateServerWithNullDataSourceConfig() {
    when(mockDatabaseConfig.getDataSourceConfig()).thenReturn(null);

    try {
      sqlSetupEbeanFactory.createServer(mockDatabaseConfig);
      assertTrue(false, "Expected NullPointerException to be thrown");
    } catch (NullPointerException e) {
      // Expected behavior
    }
  }

  private void stubUrl(String url) {
    when(mockDatabaseConfig.getDataSourceConfig()).thenReturn(mockDataSourceConfig);
    when(mockDataSourceConfig.getUrl()).thenReturn(url);
  }

  private void assertCreatesServer(MockedStatic<DatabaseFactory> databaseFactory, String url) {
    stubUrl(url);
    Database mockDatabase = mock(Database.class);
    databaseFactory.when(() -> DatabaseFactory.create(mockDatabaseConfig)).thenReturn(mockDatabase);

    Database result = sqlSetupEbeanFactory.createServer(mockDatabaseConfig);

    assertNotNull(result);
    assertEquals(result, mockDatabase);
  }

  private void assertCreatesServerWithSameUrl(
      MockedStatic<DatabaseFactory> databaseFactory, String url) {
    assertCreatesServer(databaseFactory, url);
    verify(mockDataSourceConfig).url(url);
  }

  private void assertConnectionFailureReported(
      MockedStatic<DatabaseFactory> databaseFactory, String url) {
    stubUrl(url);
    databaseFactory
        .when(() -> DatabaseFactory.create(mockDatabaseConfig))
        .thenThrow(new RuntimeException("Database connection failed"));

    try {
      sqlSetupEbeanFactory.createServer(mockDatabaseConfig);
      assertTrue(false, "Expected RuntimeException to be thrown");
    } catch (RuntimeException e) {
      assertEquals(
          e.getMessage(),
          "Failed to create SqlSetup database connection: Database connection failed");
    }
  }
}
