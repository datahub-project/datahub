package com.linkedin.datahub.upgrade.conditions;

import org.springframework.boot.ApplicationArguments;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;

/** Matches the {@code PreUpgradeCleanupAnalysis} upgrade. */
public class PreUpgradeCleanupAnalysisCondition implements Condition {
  public static final String PRE_UPGRADE_CLEANUP_ANALYSIS_ARG = "PreUpgradeCleanupAnalysis";

  @Override
  public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
    return context
        .getBeanFactory()
        .getBean(ApplicationArguments.class)
        .getNonOptionArgs()
        .contains(PRE_UPGRADE_CLEANUP_ANALYSIS_ARG);
  }

  /**
   * Matches the upgrades that need the retired-entity cleanup's checks, lookups and handlers: the
   * non-blocking system update, which deletes with them, and the pre-upgrade analysis, which only
   * reads with them.
   */
  public static class RetiredCleanupBeansCondition implements Condition {
    private final Condition nonBlockingSystemUpdate =
        new SystemUpdateCondition.NonBlockingSystemUpdateCondition();
    private final Condition analysis = new PreUpgradeCleanupAnalysisCondition();

    @Override
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
      return nonBlockingSystemUpdate.matches(context, metadata)
          || analysis.matches(context, metadata);
    }
  }
}
