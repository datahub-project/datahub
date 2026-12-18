package com.linkedin.entity.client;

import static org.testng.Assert.assertEquals;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class WrittenEntityResponsesTest {
  private static final Urn URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,a,PROD)");
  private static final Urn OTHER =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,b,PROD)");

  private static EntityResponse response(Urn urn, String aspectName, String marker) {
    return new EntityResponse()
        .setUrn(urn)
        .setEntityName(urn.getEntityType())
        .setAspects(
            new EnvelopedAspectMap(
                Map.of(
                    aspectName,
                    new EnvelopedAspect()
                        .setName(aspectName)
                        .setValue(new Aspect(new DataMap(Map.of("marker", marker)))))));
  }

  @Test
  public void testAspectsOfTheSameEntityAreMergedAndTheLaterBatchWins() {
    final Map<Urn, EntityResponse> written = new LinkedHashMap<>();

    WrittenEntityResponses.merge(
        written, List.of(response(URN, "status", "first"), response(OTHER, "status", "other")));
    WrittenEntityResponses.merge(
        written, List.of(response(URN, "ownership", "second"), response(URN, "status", "later")));

    assertEquals(written.keySet(), Set.of(URN, OTHER));
    assertEquals(written.get(URN).getAspects().keySet(), Set.of("status", "ownership"));
    assertEquals(
        written.get(URN).getAspects().get("status").getValue().data().get("marker"), "later");
  }
}
