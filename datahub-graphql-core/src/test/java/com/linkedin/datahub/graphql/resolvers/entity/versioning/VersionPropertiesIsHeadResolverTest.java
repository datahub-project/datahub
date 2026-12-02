package com.linkedin.datahub.graphql.resolvers.entity.versioning;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.VersionProperties;
import com.linkedin.datahub.graphql.generated.VersionSet;
import com.linkedin.datahub.graphql.generated.VersionTag;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import graphql.schema.DataFetchingEnvironment;
import java.util.Map;
import org.testng.annotations.Test;

public class VersionPropertiesIsHeadResolverTest {

  private static final Urn SET_URN = UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)");
  private static final Urn LIVE_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.live,PROD)");

  private static DataFetchingEnvironment env(final String label) {
    final VersionTag tag = new VersionTag();
    tag.setVersionTag(label);
    final VersionProperties source = new VersionProperties();
    source.setVersion(tag);
    source.setVersionSet(
        VersionSet.builder().setUrn(SET_URN.toString()).setType(EntityType.VERSION_SET).build());
    final QueryContext context = getMockAllowContext();
    final DataFetchingEnvironment env = mock(DataFetchingEnvironment.class);
    when(env.getSource()).thenReturn(source);
    when(env.getContext()).thenReturn(context);
    return env;
  }

  private static EntityClient clientWithSet(final VersionSetProperties properties)
      throws Exception {
    final EntityClient client = mock(EntityClient.class);
    final EntityResponse response = new EntityResponse();
    response.setAspects(
        new EnvelopedAspectMap(
            Map.of(
                Constants.VERSION_SET_PROPERTIES_ASPECT_NAME,
                new EnvelopedAspect().setValue(new Aspect(properties.data())))));
    when(client.getV2(any(), eq(Constants.VERSION_SET_ENTITY_NAME), eq(SET_URN), any()))
        .thenReturn(response);
    return client;
  }

  private static VersionSetProperties ordinarySet() {
    return new VersionSetProperties()
        .setLatest(LIVE_URN)
        .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
  }

  @Test
  public void testAnotherLabelIsNotHeadAndReadsNothing() throws Exception {
    final EntityClient client = mock(EntityClient.class);

    assertFalse(new VersionPropertiesIsHeadResolver(client).get(env("1.2.0")).get());
    verifyNoInteractions(client);
  }

  @Test
  public void testHeadLabelInASetWithAHeadIsHead() throws Exception {
    final EntityClient client = clientWithSet(ordinarySet().setHead(LIVE_URN));

    assertTrue(
        new VersionPropertiesIsHeadResolver(client)
            .get(env(VersionSnapshotMarker.HEAD_LABEL))
            .get());
  }

  @Test
  public void testHeadLabelInAnOrdinarySetIsNotHead() throws Exception {
    // A connector-produced version labelled HEAD, linked below latest (so without isLatest).
    final EntityClient client = clientWithSet(ordinarySet());

    assertFalse(
        new VersionPropertiesIsHeadResolver(client)
            .get(env(VersionSnapshotMarker.HEAD_LABEL))
            .get());
  }
}
