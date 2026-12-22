package com.linkedin.metadata.search.quality;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import io.datahubproject.test.search.RankedSearchHit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;
import org.testng.annotations.Test;

/**
 * The business-name-oriented tier profile ({@code business-name-oriented-tiers}) of the
 * search-quality pack. It checks that a deployment can configure keyword search to rank in fixed
 * tiers by how well a plainly typed query matches an asset's name or alternative name: an exact
 * match on the name, an exact match on an alternative name, a prefix match on the name, a prefix
 * match on an alternative name, an all-words match on the name, an all-words match on an
 * alternative name, a path match, then any-word matches. The {@code flood} group checks that a
 * flood of weaker matches does not push a stronger one down. Probes name the stored template the
 * pack carries. Default ranking is unchanged: the core tests run here too, on the shipped
 * templates. The template reads {@code display_name}, {@code user_defined_1} and {@code
 * path_segments}, so the tests turn on the mapping setting that adds them.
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

  /** The profile's template reads the three fields the mapping setting adds. */
  @Override
  protected boolean templateFieldsEnabled() {
    return true;
  }

  @Nonnull
  @Override
  protected Set<String> profileGroups() {
    return Set.of(EXACT_AS_TYPED, BUSINESS_NAME_ORIENTED_TIERS, FLOOD, PAGING, NAME_ORDER);
  }

  /**
   * The headline case: a name typed exactly as it is stored is an exact match and comes first,
   * whether the name is in a name aspect or only in the key.
   */
  @Test
  public void testExactAsTypedProbes() throws Exception {
    assertProbeGroup(EXACT_AS_TYPED, 6);
  }

  @Test
  public void testBusinessNameOrientedTiersProbes() throws Exception {
    assertProbeGroup(BUSINESS_NAME_ORIENTED_TIERS, 60);
  }

  @Test
  public void testFloodProbes() throws Exception {
    assertProbeGroup(FLOOD, 19);
  }

  /**
   * The long-tail queries of the core pack under the stored template. Each probe lists the {@link
   * NameOrderChecks} it asks for, read from the names its first twenty results matched on. The
   * probes that name assets are scored as every other probe is.
   */
  @Test
  public void testNameOrderProbes() throws Exception {
    assertProbeGroup(NAME_ORDER, 35);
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

  /**
   * A flood stays in tier order page after page. Each walk lists the flood's assets by tier, as the
   * catalog was written, and {@link TierWalkChecks} grades the results against them. A walk of the
   * whole flood goes on until a page comes back short and must cover at least the pages it names.
   */
  @Test
  public void testTiersHoldAcrossPages() throws Exception {
    List<JsonNode> walks =
        judgments(PAGING).stream().filter(walk -> walk.path("tiers").isArray()).toList();
    assertEquals(walks.size(), 7, "tier walks loaded");
    List<String> failures = new ArrayList<>();
    for (JsonNode walk : walks) {
      String id = walk.path("id").asText();
      int size = walk.path("pageSize").asInt();
      int pages = walk.path("pages").asInt();
      boolean wholeFlood = walk.path("wholeFlood").asBoolean();
      List<TierWalkChecks.Tier> tiers = new ArrayList<>();
      int assets = 0;
      for (JsonNode tier : walk.path("tiers")) {
        Set<String> urns = new HashSet<>();
        tier.path("urns").forEach(urn -> urns.add(urn.asText()));
        tiers.add(new TierWalkChecks.Tier(tier.path("name").asText(), urns));
        assets += urns.size();
      }
      // One page past the flood, so a result the catalog does not expect is read too.
      int lastPage = wholeFlood ? assets / size + 2 : pages;
      List<RankedSearchHit> hits = new ArrayList<>();
      int fullPages = 0;
      for (int page = 0; page < lastPage; page++) {
        List<RankedSearchHit> read = page(walk, page * size, size).getHits();
        hits.addAll(read);
        if (read.size() < size) {
          break;
        }
        fullPages++;
      }
      if (fullPages < pages) {
        failures.add(id + ": " + fullPages + " full pages, fewer than " + pages);
      }
      for (String failure : TierWalkChecks.failures(hits, tiers, size, wholeFlood)) {
        failures.add(id + ": " + failure);
      }
    }
    assertTrue(failures.isEmpty(), String.join("\n", failures));
  }

  @Nonnull
  private static List<String> urns(@Nonnull List<RankedSearchHit> hits) {
    return hits.stream().map(RankedSearchHit::getUrn).toList();
  }
}
