package com.linkedin.datahub.graphql.types.versioning;

import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.VersionSet;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import java.util.Map;
import org.testng.annotations.Test;

public class VersionSetMapperTest {

  private static final Urn LATEST_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events_v2,PROD)");
  private static final Urn HEAD_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events,PROD)");

  private static VersionSet map(final VersionSetProperties properties) {
    return VersionSetMapper.map(
        null,
        new EntityResponse()
            .setEntityName(VERSION_SET_ENTITY_NAME)
            .setUrn(UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)"))
            .setAspects(
                new EnvelopedAspectMap(
                    Map.of(
                        VERSION_SET_PROPERTIES_ASPECT_NAME,
                        new EnvelopedAspect().setValue(new Aspect(properties.data()))))));
  }

  private static VersionSetProperties ordinarySet() {
    return new VersionSetProperties()
        .setLatest(LATEST_URN)
        .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING);
  }

  @Test
  public void testHeadIsMappedOnlyWhenTheSetHasOne() {
    assertEquals(map(ordinarySet().setHead(HEAD_URN)).getHead().getUrn(), HEAD_URN.toString());
    assertNull(map(ordinarySet()).getHead());
  }
}
