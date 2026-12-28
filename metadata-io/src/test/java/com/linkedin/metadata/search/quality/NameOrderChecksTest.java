package com.linkedin.metadata.search.quality;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import io.datahubproject.test.search.RankedSearchHit;
import java.util.List;
import org.testng.annotations.Test;

public class NameOrderChecksTest {
  private static final String S3_KEY = "longtail-core-data/mongo/adoption/pet_profiles";

  private static RankedSearchHit dataset(String platform, String key, String... names) {
    return new RankedSearchHit(
        "urn:li:dataset:(urn:li:dataPlatform:" + platform + "," + key + ",PROD)",
        "dataset",
        "",
        "",
        1.0,
        List.of(names).stream().map(name -> "name " + name).toList());
  }

  private static List<String> tiersInOrder(String query, RankedSearchHit... hits) {
    return NameOrderChecks.failures(query, List.of(NameOrderChecks.TIERS_IN_ORDER), List.of(hits));
  }

  @Test
  public void testDatasetWithNoNameAspectIsAnExactMatchOnItsLastKeySegment() {
    RankedSearchHit keyOnly = dataset("s3", S3_KEY, S3_KEY);
    RankedSearchHit prefix = dataset("dbt", "shop.pet_profiles_daily", "pet_profiles_daily");

    assertTrue(tiersInOrder("pet profiles", keyOnly, prefix).isEmpty());
    assertEquals(tiersInOrder("pet profiles", prefix, keyOnly).size(), 1);
  }

  @Test
  public void testMatchOnAnotherKeySegmentIsNeitherExactNorPrefix() {
    RankedSearchHit keyOnly = dataset("s3", S3_KEY, S3_KEY);
    RankedSearchHit prefix = dataset("dbt", "shop.adoption_events", "adoption_events");

    assertTrue(tiersInOrder("adoption", prefix, keyOnly).isEmpty());
    assertEquals(tiersInOrder("adoption", keyOnly, prefix).size(), 1);
    assertEquals(tiersInOrder("mongo", keyOnly, dataset("dbt", "shop.mongo", "mongo")).size(), 1);
  }

  @Test
  public void testNamedDatasetKeepsItsName() {
    RankedSearchHit named = dataset("dbt", "adoption.pets", "adoption.pets", "Adoption");
    RankedSearchHit prefix = dataset("dbt", "shop.adoption_events", "adoption_events");

    assertTrue(tiersInOrder("adoption", named, prefix).isEmpty());
  }
}
