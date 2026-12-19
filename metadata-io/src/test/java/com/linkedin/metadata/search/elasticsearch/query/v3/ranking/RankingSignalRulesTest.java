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
import com.linkedin.search.template.RankingValueAggregation;
import java.util.List;
import org.testng.annotations.Test;

public class RankingSignalRulesTest {
  @Test
  public void testANonProductionNameSignalMayCarryAWordList() {
    check(signal(RankingSignalKind.NON_PRODUCTION_NAME, null, null));
    check(
        signal(
            RankingSignalKind.NON_PRODUCTION_NAME,
            null,
            new RankingKeywordMatch()
                .setValues(new StringArray("sandbox", "scratch"))
                .setExcludedValues(new StringArray("prod"))));

    assertThrows(
        SearchTemplateException.class,
        () ->
            check(
                signal(
                    RankingSignalKind.NON_PRODUCTION_NAME,
                    null,
                    new RankingKeywordMatch()
                        .setValues(new StringArray("sandbox"))
                        .setPresence(RankingKeywordPresence.EXISTS))));
    assertThrows(
        SearchTemplateException.class,
        () ->
            check(signal(RankingSignalKind.NON_PRODUCTION_NAME, null, new RankingKeywordMatch())));
  }

  @Test
  public void testKeywordMatchIsRequiredOnAKeywordSignalAndRejectedOnOtherKinds() {
    RankingKeywordMatch match = new RankingKeywordMatch().setValues(new StringArray("gold"));
    check(signal(RankingSignalKind.FIELD_KEYWORD, "tier", match));
    assertThrows(
        SearchTemplateException.class,
        () -> check(signal(RankingSignalKind.FIELD_KEYWORD, "tier", null)));
    assertThrows(
        SearchTemplateException.class,
        () -> check(signal(RankingSignalKind.FIELD_BOOLEAN, "hasOwners", match)));
    assertThrows(
        SearchTemplateException.class,
        () -> check(signal(RankingSignalKind.BACKUP_NAME, null, match)));
  }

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

  @Test
  public void testTheEngineStageRejectsWhatItCannotCompile() {
    RankingSignal ageWithinACentury = age(36_500.0);
    RankingSignal curve = curve(RankingSignalKind.FIELD_NUMBER, "usage", 2.0, 1.0);
    RankingSignal nonProd =
        signal(
            RankingSignalKind.NON_PRODUCTION_NAME,
            null,
            new RankingKeywordMatch().setValues(new StringArray("sandbox")));
    RankingSignalRules.checkEngineStageSignals(List.of(ageWithinACentury, curve, nonProd, score()));

    RankingSignal scoreForDatasets = score();
    scoreForDatasets.setEntityTypes(new StringArray("dataset"));
    RankingSignal scoreButTags = score();
    scoreButTags.setExcludedEntityTypes(new StringArray("tag"));
    RankingSignal aggregatedNone = curve(RankingSignalKind.FIELD_NUMBER, "usage", 2.0, 1.0);
    aggregatedNone.getNormalization().setType(RankingNormalizationType.NONE);
    aggregatedNone.setValueAggregation(RankingValueAggregation.MAX);
    for (RankingSignal invalid :
        List.of(
            signal(RankingSignalKind.SYSTEM_TAG, null, null),
            scoreForDatasets,
            scoreButTags,
            age(36_501.0),
            curve(RankingSignalKind.FIELD_NUMBER, "usage", 0.0, 1.0),
            curve(RankingSignalKind.FIELD_NUMBER, "usage", -1.0, 1.0),
            aggregatedNone,
            curve(RankingSignalKind.FIELD_NUMBER, "usage", 1e13, 3.0))) {
      assertThrows(
          String.valueOf(invalid),
          SearchTemplateException.class,
          () -> RankingSignalRules.checkEngineStageSignals(List.of(invalid)));
    }
  }

  @Test
  public void testTheWindowStageTakesNoNonProductionWordList() {
    RankingSignalRules.checkWindowStageSignals(
        List.of(
            signal(RankingSignalKind.NON_PRODUCTION_NAME, null, null),
            signal(
                RankingSignalKind.FIELD_KEYWORD,
                "tier",
                new RankingKeywordMatch().setValues(new StringArray("gold")))));

    assertThrows(
        SearchTemplateException.class,
        () ->
            RankingSignalRules.checkWindowStageSignals(
                List.of(
                    signal(
                        RankingSignalKind.NON_PRODUCTION_NAME,
                        null,
                        new RankingKeywordMatch().setValues(new StringArray("sandbox"))))));
  }

  private static void check(RankingSignal signal) {
    RankingSignalRules.checkSignals(List.of(signal), null, null, 32);
  }

  private static RankingSignal score() {
    RankingSignal signal = signal(RankingSignalKind.SCORE, null, null);
    signal.getNormalization().setType(RankingNormalizationType.LOG_SIGMOID);
    return signal;
  }

  private static RankingSignal age(double inputMax) {
    RankingSignal signal = curve(RankingSignalKind.FIELD_AGE_DAYS, "lastModified", 2.0, 1.0);
    signal.getNormalization().setInputMax(inputMax);
    return signal;
  }

  /** A {@code LINEAR} signal from {@code outputMin} 0.5 to {@code outputMax}. */
  private static RankingSignal curve(
      RankingSignalKind kind, String field, double outputMax, double boost) {
    RankingSignal signal = signal(kind, field, null);
    signal.setBoost(boost);
    signal.setNormalization(
        new RankingNormalization()
            .setType(RankingNormalizationType.LINEAR)
            .setInputMin(0.0)
            .setInputMax(100.0)
            .setOutputMin(0.5)
            .setOutputMax(outputMax));
    return signal;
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
