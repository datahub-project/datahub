package com.linkedin.metadata.connectionregistry;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.urn.UrnUtils;
import java.util.Collections;
import java.util.List;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ClaimIntentTest {

  private static final String NAMESPACE = "postgres://pg.internal:5432";
  private static final String TOO_LONG = "x".repeat(2_000);

  @Test
  public void testAReportedClaimNamesItsPlatformAndInstance() {
    ClaimIntent intent = ClaimIntent.of("postgres", NAMESPACE, "pg_a", "PROD", null);

    assertEquals(intent.platform(), UrnUtils.getUrn("urn:li:dataPlatform:postgres"));
    assertEquals(
        intent.instance(),
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,pg_a)"));
    assertEquals(intent.fingerprints(), List.of());
    assertNull(ClaimIntent.of("postgres", NAMESPACE, " ", null, null).instance());
  }

  @DataProvider
  public Object[][] malformed() {
    return new Object[][] {
      {null, NAMESPACE, "pg_a", "PROD", null},
      {" ", NAMESPACE, "pg_a", "PROD", null},
      {TOO_LONG, NAMESPACE, "pg_a", "PROD", null},
      {"postgres", null, "pg_a", "PROD", null},
      {"postgres", TOO_LONG, "pg_a", "PROD", null},
      {"postgres", NAMESPACE, TOO_LONG, "PROD", null},
      {"postgres", NAMESPACE, "pg_a", TOO_LONG, null},
      {"postgres", NAMESPACE, "pg_a", "PROD", Collections.singletonList(null)},
      {"postgres", NAMESPACE, "pg_a", "PROD", List.of(TOO_LONG)},
      {"postgres", NAMESPACE, "pg_a", "PROD", Collections.nCopies(1_000, "postgres:sysid:1")},
    };
  }

  @Test(dataProvider = "malformed")
  public void testAMissingOrOversizedFieldIsRefused(
      String platform, String namespace, String instance, String env, List<String> fingerprints) {
    assertThrows(
        InvalidClaimRequest.class,
        () -> ClaimIntent.of(platform, namespace, instance, env, fingerprints));
  }
}
