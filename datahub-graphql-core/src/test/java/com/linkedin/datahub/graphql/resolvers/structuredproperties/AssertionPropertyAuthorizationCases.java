package com.linkedin.datahub.graphql.resolvers.structuredproperties;

import static com.linkedin.metadata.Constants.ASSERTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;

import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.FreshnessAssertionInfo;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.Set;
import javax.annotation.Nullable;
import org.mockito.Mockito;
import org.testng.annotations.DataProvider;

/**
 * Who may set structured properties on an assertion through GraphQL: Edit Entity Properties on the
 * assertion, or Edit Entity Assertions on the asset it asserts, as for the assertion mutations.
 */
public final class AssertionPropertyAuthorizationCases {

  static final Urn ASSERTION_URN = UrnUtils.getUrn("urn:li:assertion:test");
  static final Urn DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,asserted,PROD)");
  private static final Urn OTHER_DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,other,PROD)");

  private AssertionPropertyAuthorizationCases() {}

  /** Rows: target, privilege, resource it is granted on, stored assertionInfo, write allowed. */
  @DataProvider(name = "assertionTargets")
  public static Object[][] assertionTargets() {
    return new Object[][] {
      {ASSERTION_URN, "EDIT_ENTITY_ASSERTIONS", DATASET_URN, freshnessOn(DATASET_URN), true},
      {ASSERTION_URN, "EDIT_ENTITY_ASSERTIONS", OTHER_DATASET_URN, freshnessOn(DATASET_URN), false},
      {ASSERTION_URN, "EDIT_ENTITY", DATASET_URN, freshnessOn(DATASET_URN), true},
      // The stored entityUrn is the assertee when the type-specific record does not name one.
      {
        ASSERTION_URN,
        "EDIT_ENTITY_ASSERTIONS",
        DATASET_URN,
        new AssertionInfo().setType(AssertionType.FRESHNESS).setEntityUrn(DATASET_URN),
        true
      },
      {ASSERTION_URN, "EDIT_ENTITY_PROPERTIES", ASSERTION_URN, freshnessOn(DATASET_URN), true},
      // No assertee to authorize against.
      {
        ASSERTION_URN,
        "EDIT_ENTITY_ASSERTIONS",
        DATASET_URN,
        new AssertionInfo().setType(AssertionType.FRESHNESS),
        false
      },
      {ASSERTION_URN, "EDIT_ENTITY_ASSERTIONS", DATASET_URN, null, false},
      // The fallback is for assertions only.
      {DATASET_URN, "EDIT_ENTITY_ASSERTIONS", DATASET_URN, null, false},
    };
  }

  /**
   * A client where {@code assetUrn} exists with no properties and the assertion has {@code info}.
   */
  static EntityClient entityClient(Urn assetUrn, @Nullable AssertionInfo info) throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);
    Mockito.when(client.exists(any(), eq(assetUrn))).thenReturn(true);
    StructuredProperties empty =
        new StructuredProperties().setProperties(new StructuredPropertyValueAssignmentArray());
    Mockito.when(
            client.getV2(
                any(),
                eq(assetUrn.getEntityType()),
                eq(assetUrn),
                eq(Set.of(STRUCTURED_PROPERTIES_ASPECT_NAME))))
        .thenReturn(response(STRUCTURED_PROPERTIES_ASPECT_NAME, empty.data()));
    if (info != null) {
      Mockito.when(
              client.getV2(
                  any(),
                  eq(ASSERTION_URN.getEntityType()),
                  eq(ASSERTION_URN),
                  eq(Set.of(ASSERTION_INFO_ASPECT_NAME))))
          .thenReturn(response(ASSERTION_INFO_ASPECT_NAME, info.data()));
    }
    return client;
  }

  private static EntityResponse response(String aspectName, com.linkedin.data.DataMap data) {
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspects.put(aspectName, new EnvelopedAspect().setValue(new Aspect(data)));
    return new EntityResponse().setAspects(aspects);
  }

  private static AssertionInfo freshnessOn(Urn entityUrn) {
    return new AssertionInfo()
        .setType(AssertionType.FRESHNESS)
        .setFreshnessAssertion(new FreshnessAssertionInfo().setEntity(entityUrn));
  }
}
