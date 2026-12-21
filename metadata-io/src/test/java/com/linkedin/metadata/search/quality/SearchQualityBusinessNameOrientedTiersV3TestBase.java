package com.linkedin.metadata.search.quality;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.datahubproject.test.search.RankedSearchHit;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

/**
 * The business-name-oriented tier profile ({@code business-name-oriented-tiers}) of the
 * search-quality pack. It checks that a deployment can configure keyword search to rank in fixed
 * tiers by how well a plainly typed query matches an asset's name or alternative name: an exact
 * match, a prefix match, an all-words match, a path match, then any-word matches. The {@code flood}
 * group checks that a flood of weaker matches does not push a stronger one down. Probes name the
 * stored template the pack carries. Default ranking is unchanged: the core tests run here too, on
 * the shipped templates. The template reads only fields and variables the stock mapping and render
 * context have, so the profile holds the probes that such a template passes.
 */
public abstract class SearchQualityBusinessNameOrientedTiersV3TestBase
    extends SearchQualityV3TestBase {
  private static final String EXACT_AS_TYPED = "exact-as-typed";
  private static final String BUSINESS_NAME_ORIENTED_TIERS = "business-name-oriented-tiers";
  private static final String FLOOD = "flood";
  private static final String PAGING = "tier-paging";
  private static final String NAME_ORDER = "name-order";

  @Nonnull
  @Override
  protected String profile() {
    return BUSINESS_NAME_ORIENTED_TIERS;
  }

  @Nonnull
  @Override
  protected Set<String> profileGroups() {
    return Set.of(EXACT_AS_TYPED, BUSINESS_NAME_ORIENTED_TIERS, FLOOD, PAGING, NAME_ORDER);
  }

  /** The headline case: a name typed exactly as it is stored is an exact match and comes first. */
  @Test
  public void testExactAsTypedProbes() throws Exception {
    assertProbeGroup(EXACT_AS_TYPED, 3);
  }

  @Test
  public void testBusinessNameOrientedTiersProbes() throws Exception {
    assertProbeGroup(BUSINESS_NAME_ORIENTED_TIERS, 40);
  }

  @Test
  public void testFloodProbes() throws Exception {
    assertProbeGroup(FLOOD, 14);
  }

  /**
   * The long-tail queries of the core pack under the stored template. Each probe lists the {@link
   * NameOrderChecks} it asks for, read from the names its first twenty results matched on. The
   * probes that name assets are scored as every other probe is.
   */
  @Test
  public void testNameOrderProbes() throws Exception {
    assertProbeGroup(NAME_ORDER, 34);
    List<String> failures = new ArrayList<>();
    for (JsonNode probe : judgments(NAME_ORDER)) {
      if (!probe.path("nameOrder").isArray()) {
        continue;
      }
      List<String> asked = new ArrayList<>();
      probe.path("nameOrder").forEach(check -> asked.add(check.asText()));
      failures.addAll(
          NameOrderChecks.failures(
              probe.path("query").asText(),
              asked,
              page(probe, 0, NameOrderChecks.WINDOW).getHits()));
    }
    assertTrue(failures.isEmpty(), String.join("\n", failures));
  }

  /**
   * Walking a flood page by page returns what one large page returns, in the same order, so no
   * result repeats or goes missing between pages.
   */
  @Test
  public void testPagingIsStable() throws Exception {
    List<JsonNode> walks = judgments(PAGING);
    assertFalse(walks.isEmpty(), "paging walks were not loaded");
    for (JsonNode walk : walks) {
      int size = walk.path("pageSize").asInt();
      int pages = walk.path("pages").asInt();
      List<String> paged = new ArrayList<>();
      for (int page = 0; page < pages; page++) {
        paged.addAll(urns(page(walk, page * size, size).getHits()));
      }
      List<String> whole = urns(page(walk, 0, size * pages).getHits());
      assertEquals(whole.size(), size * pages, walk.path("id").asText() + " flood is too small");
      assertEquals(paged, whole, walk.path("id").asText());
    }
  }

  @Nonnull
  private static List<String> urns(@Nonnull List<RankedSearchHit> hits) {
    return hits.stream().map(RankedSearchHit::getUrn).toList();
  }
}
