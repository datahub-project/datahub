package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertThrows;

import com.linkedin.data.template.StringArray;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalArray;
import com.linkedin.search.template.RankingSignalKind;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRanking;
import com.linkedin.search.template.SearchTemplateRankingRescore;
import com.linkedin.search.template.SearchTemplateRetrieval;
import java.util.List;
import org.testng.annotations.Test;

public class SearchTemplateEngineStageLeafLimitTest extends SearchTemplateFixture {
  private static final String URN = "urn:li:searchTemplate:leafLimit";
  private static final String MATCH_ALL = "{ \"match_all\": {} }";

  /**
   * The merged write check counts the engine stage with the query, so a template whose query fits
   * under the leaf limit and whose engine stage takes it over is rejected when it is written, not
   * on its first search.
   */
  @Test
  public void testTheMergedEngineStageCountsTowardTheLeafLimit() {
    // The match_all body is one leaf; the engine stage adds a function score over three flags
    int limit = 2;
    SearchTemplateChecks.checkMerged(merge(body("Plain", MATCH_ALL, null)), limit);
    SearchTemplateChecks.checkMerged(merge(ranked()), 1024);
    assertThrows(
        SearchTemplateException.class,
        () -> SearchTemplateChecks.checkMerged(merge(ranked()), limit));
  }

  /** A vector rung never attaches the engine stage, so its clauses do not count there. */
  @Test
  public void testAVectorRungsEngineStageDoesNotCountTowardTheLeafLimit() {
    SearchTemplateProperties vector = ranked();
    vector.setRetrieval(new SearchTemplateRetrieval().setMode("vector"));
    SearchTemplateChecks.checkMerged(merge(vector), 2);
  }

  private MergedSearchTemplate merge(SearchTemplateProperties properties) {
    return loader.preview(opContext, retriever, URN, properties);
  }

  private static SearchTemplateProperties ranked() {
    SearchTemplateProperties properties = body("Ranked", MATCH_ALL, null);
    properties.setCapabilities(new StringArray(SearchTemplateCapabilities.RANKING_RESCORE));
    properties.setRanking(
        new SearchTemplateRanking()
            .setRescore(
                new SearchTemplateRankingRescore()
                    .setSignals(
                        new RankingSignalArray(
                            List.of(flag("hasOwners"), flag("hasDomain"), flag("deprecated"))))));
    return properties;
  }

  private static RankingSignal flag(String field) {
    return new RankingSignal()
        .setName(field)
        .setKind(RankingSignalKind.FIELD_BOOLEAN)
        .setField(field)
        .setBoost(1.0)
        .setNormalization(
            new RankingNormalization()
                .setType(RankingNormalizationType.BOOLEAN)
                .setTrueValue(2.0)
                .setFalseValue(1.0));
  }
}
