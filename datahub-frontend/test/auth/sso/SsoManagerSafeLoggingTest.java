package auth.sso;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import com.datahub.authentication.Authentication;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.typesafe.config.ConfigFactory;
import java.util.Map;
import org.apache.http.impl.client.CloseableHttpClient;
import org.junit.jupiter.api.Test;

class SsoManagerSafeLoggingTest {

  private static final String MALFORMED_SETTINGS =
      "{\"clientSecret\":\"s3cr3t-value\",\"privateKey\":\"MIIEkey";

  @Test
  void jsonErrorDescriptionDoesNotQuoteTheSettings() {
    final Exception error =
        assertThrows(Exception.class, () -> new ObjectMapper().readTree(MALFORMED_SETTINGS));

    final String logged = SsoErrors.describeSafely(error);
    assertFalse(logged.contains("s3cr3t-value"));
    assertFalse(logged.contains("MIIEkey"));
  }

  /** What SsoManager logs when the settings from GMS don't parse. */
  @Test
  void malformedSettingsFailWithoutTheSettingsInTheError() {
    final RuntimeException error =
        assertThrows(
            RuntimeException.class, () -> new SsoConfigs.Builder<>().from(MALFORMED_SETTINGS));

    assertNull(error.getCause());
    final String logged = SsoErrors.describeSafely(error);
    assertFalse(logged.contains("s3cr3t-value"));
    assertFalse(logged.contains("MIIEkey"));
  }

  /** OIDC enabled in the static config but incomplete: the error is logged, no provider is set. */
  @Test
  void invalidStaticOidcConfigLeavesNoProvider() {
    final SsoManager manager =
        new SsoManager(
            ConfigFactory.parseMap(
                Map.of(
                    "auth.oidc.enabled", "true",
                    "auth.oidc.clientId", "client",
                    "auth.baseUrl", "https://datahub.example.com")),
            mock(Authentication.class),
            "http://localhost/sso-settings",
            mock(CloseableHttpClient.class));

    assertDoesNotThrow(manager::initializeSsoProvider);
    assertNull(manager.getSsoProvider());
  }
}
