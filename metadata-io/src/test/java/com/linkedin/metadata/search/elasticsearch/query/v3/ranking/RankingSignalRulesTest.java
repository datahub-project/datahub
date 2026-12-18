package com.linkedin.metadata.search.elasticsearch.query.v3.ranking;

import static org.testng.Assert.assertThrows;

import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateException;
import com.linkedin.search.template.RankingBooleanOperator;
import com.linkedin.search.template.RankingKeywordMatch;
import com.linkedin.search.template.RankingKeywordPresence;
import com.linkedin.search.template.RankingNormalization;
import com.linkedin.search.template.RankingNormalizationType;
import com.linkedin.search.template.RankingSignal;
import com.linkedin.search.template.RankingSignalKind;
import java.util.List;
import org.testng.annotations.Test;

public class RankingSignalRulesTest {
  @Test
  public void testAListReferenceIsAValueAndASideIsInlineOrAList() {
    check(
        signal(
            RankingSignalKind.FIELD_KEYWORD,
            "tier",
            new RankingKeywordMatch().setValuesList("gold")));
    check(
        signal(
            RankingSignalKind.FIELD_KEYWORD,
            "tier",
            new RankingKeywordMatch()
                .setValues(new StringArray("gold"))
                .setExcludedValuesList("retired")));

    for (RankingKeywordMatch invalid :
        List.of(
            new RankingKeywordMatch().setValuesList("gold").setValues(new StringArray("silver")),
            new RankingKeywordMatch()
                .setExcludedValuesList("retired")
                .setExcludedValues(new StringArray("old")),
            new RankingKeywordMatch().setValuesList("not-a-name"))) {
      assertThrows(
          String.valueOf(invalid),
          SearchTemplateException.class,
          () -> check(signal(RankingSignalKind.FIELD_KEYWORD, "tier", invalid)));
    }
  }

  /** NOT_EXISTS with AND rejects a list side as it rejects inline words; OR may combine them. */
  @Test
  public void testNotExistsWithAndRejectsAListSide() {
    assertThrows(
        SearchTemplateException.class,
        () ->
            check(
                signal(
                    RankingSignalKind.FIELD_KEYWORD,
                    "tier",
                    new RankingKeywordMatch()
                        .setValuesList("gold")
                        .setOperator(RankingBooleanOperator.AND)
                        .setPresence(RankingKeywordPresence.NOT_EXISTS))));
    check(
        signal(
            RankingSignalKind.FIELD_KEYWORD,
            "tier",
            new RankingKeywordMatch()
                .setValuesList("gold")
                .setOperator(RankingBooleanOperator.OR)
                .setPresence(RankingKeywordPresence.NOT_EXISTS)));
  }

  private static void check(RankingSignal signal) {
    RankingSignalRules.checkSignals(List.of(signal), null, null, 32);
  }

  private static RankingSignal signal(
      RankingSignalKind kind, String field, RankingKeywordMatch keywordMatch) {
    RankingSignal signal = new RankingSignal();
    signal.setName("signal");
    signal.setKind(kind);
    if (field != null) {
      signal.setField(field);
    }
    if (keywordMatch != null) {
      signal.setKeywordMatch(keywordMatch);
    }
    signal.setNormalization(new RankingNormalization().setType(RankingNormalizationType.BOOLEAN));
    signal.setBoost(1.0);
    return signal;
  }
}
